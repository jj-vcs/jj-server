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
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures::{Stream, StreamExt as _};
use jj_server_common::backend::backend_service_server::{BackendService, BackendServiceServer};
use jj_server_common::backend::*;
use jj_server_common::op_store::op_store_service_server::{OpStoreService, OpStoreServiceServer};
use jj_server_common::op_store::*;
use sha1::{Digest as _, Sha1};
use tonic::{Request, Response, Status, Streaming};

use super::super::DaemonProxy;
use super::{git_tree_id, req_with_upstream};
use crate::cache::TwoTierCache;
use crate::upstream::UpstreamPool;

fn sha1_20(data: &[u8]) -> Vec<u8> {
    let mut h = Sha1::new();
    h.update(format!("blob {}\0", data.len()).as_bytes());
    h.update(data);
    h.finalize().to_vec()
}

#[derive(Clone, Default)]
struct BatchUpstream {
    deny_writes: Arc<AtomicBool>,
    read_file_calls: Arc<AtomicUsize>,
    read_symlink_calls: Arc<AtomicUsize>,
    read_tree_calls: Arc<AtomicUsize>,
    read_commit_calls: Arc<AtomicUsize>,
    read_view_calls: Arc<AtomicUsize>,
    read_op_calls: Arc<AtomicUsize>,
    stored_commit: Arc<std::sync::Mutex<Option<Commit>>>,
}

#[tonic::async_trait]
impl BackendService for BatchUpstream {
    type ReadFileStream =
        Pin<Box<dyn Stream<Item = Result<ReadFileResponse, Status>> + Send + 'static>>;

    async fn register_project(
        &self,
        _: Request<RegisterProjectRequest>,
    ) -> Result<Response<RegisterProjectResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn register_repository(
        &self,
        _: Request<RegisterRepositoryRequest>,
    ) -> Result<Response<RegisterRepositoryResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn delete_repository(
        &self,
        _: Request<DeleteRepositoryRequest>,
    ) -> Result<Response<DeleteRepositoryResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn read_commit(
        &self,
        _: Request<ReadCommitRequest>,
    ) -> Result<Response<ReadCommitResponse>, Status> {
        self.read_commit_calls.fetch_add(1, Ordering::SeqCst);
        let commit = self.stored_commit.lock().unwrap().clone();
        Ok(Response::new(ReadCommitResponse { commit }))
    }
    async fn write_commit(
        &self,
        _: Request<WriteCommitRequest>,
    ) -> Result<Response<WriteCommitResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn list_commits(
        &self,
        _: Request<ListCommitsRequest>,
    ) -> Result<Response<ListCommitsResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn resolve_commit_prefix(
        &self,
        _: Request<ResolveCommitPrefixRequest>,
    ) -> Result<Response<ResolveCommitPrefixResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn resolve_change_prefix(
        &self,
        _: Request<ResolveChangePrefixRequest>,
    ) -> Result<Response<ResolveChangePrefixResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn read_tree(
        &self,
        _: Request<ReadTreeRequest>,
    ) -> Result<Response<ReadTreeResponse>, Status> {
        self.read_tree_calls.fetch_add(1, Ordering::SeqCst);
        Err(Status::not_found("not cached"))
    }
    async fn write_tree(
        &self,
        _: Request<WriteTreeRequest>,
    ) -> Result<Response<WriteTreeResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn read_file(
        &self,
        _: Request<ReadFileRequest>,
    ) -> Result<Response<Self::ReadFileStream>, Status> {
        self.read_file_calls.fetch_add(1, Ordering::SeqCst);
        Err(Status::not_found("not cached"))
    }
    async fn write_file(
        &self,
        _: Request<WriteFileRequest>,
    ) -> Result<Response<WriteFileResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn write_file_stream(
        &self,
        _: Request<Streaming<WriteFileChunk>>,
    ) -> Result<Response<WriteFileResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn read_symlink(
        &self,
        _: Request<ReadSymlinkRequest>,
    ) -> Result<Response<ReadSymlinkResponse>, Status> {
        self.read_symlink_calls.fetch_add(1, Ordering::SeqCst);
        Err(Status::not_found("not cached"))
    }
    async fn write_symlink(
        &self,
        _: Request<WriteSymlinkRequest>,
    ) -> Result<Response<WriteSymlinkResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn write_files(
        &self,
        request: Request<WriteFilesRequest>,
    ) -> Result<Response<WriteFilesResponse>, Status> {
        if self.deny_writes.load(Ordering::SeqCst) {
            return Err(Status::permission_denied("denied"));
        }
        let ids = request
            .into_inner()
            .files
            .into_iter()
            .map(|f| sha1_20(&f.content))
            .collect();
        Ok(Response::new(WriteFilesResponse { file_ids: ids }))
    }
    async fn batch_write(
        &self,
        request: Request<BatchWriteRequest>,
    ) -> Result<Response<BatchWriteResponse>, Status> {
        if self.deny_writes.load(Ordering::SeqCst) {
            return Err(Status::permission_denied("denied"));
        }
        let req = request.into_inner();
        let file_ids: Vec<Vec<u8>> = req.files.iter().map(|f| sha1_20(&f.content)).collect();
        let symlink_ids: Vec<Vec<u8>> = req
            .symlinks
            .iter()
            .map(|s| sha1_20(s.target.as_bytes()))
            .collect();
        let tree_ids: Vec<Vec<u8>> = req
            .trees
            .iter()
            .enumerate()
            .map(|(i, item)| {
                if item.entries.is_empty() {
                    jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()
                } else if let Ok(raw) =
                    jj_server_common::validate_and_serialize_git_tree_bytes(&item.entries)
                {
                    let mut h = Sha1::new();
                    h.update(format!("tree {}\0", raw.len()).as_bytes());
                    h.update(&raw);
                    h.finalize().to_vec()
                } else {
                    vec![0x40 + i as u8; 20]
                }
            })
            .collect();
        let mut commit_ids = Vec::new();
        for (i, item) in req.commits.into_iter().enumerate() {
            let cid = vec![0x60 + i as u8; 20];
            if let Some(mut c) = item.commit {
                c.commit_id = cid.clone();
                c.external_ids
                    .insert("actor-sub".to_string(), b"server-stamped".to_vec());
                *self.stored_commit.lock().unwrap() = Some(c);
            }
            commit_ids.push(cid);
        }
        let publish = req.publish.map(|_| PublishOperationResponse {
            replayed: false,
            workspace: None,
            view_id: vec![0x71; 16],
            operation_id: vec![0x72; 16],
            current_op_head_ids: vec![vec![0x72; 16]],
        });
        Ok(Response::new(BatchWriteResponse {
            file_ids,
            symlink_ids,
            tree_ids,
            commit_ids,
            publish,
        }))
    }
}

#[tonic::async_trait]
impl OpStoreService for BatchUpstream {
    async fn read_operation(
        &self,
        _: Request<ReadOperationRequest>,
    ) -> Result<Response<ReadOperationResponse>, Status> {
        self.read_op_calls.fetch_add(1, Ordering::SeqCst);
        Err(Status::not_found("not cached"))
    }
    async fn write_operation(
        &self,
        _: Request<WriteOperationRequest>,
    ) -> Result<Response<WriteOperationResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn resolve_operation_prefix(
        &self,
        _: Request<ResolveOperationPrefixRequest>,
    ) -> Result<Response<ResolveOperationPrefixResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn read_view(
        &self,
        _: Request<ReadViewRequest>,
    ) -> Result<Response<ReadViewResponse>, Status> {
        self.read_view_calls.fetch_add(1, Ordering::SeqCst);
        Err(Status::not_found("not cached"))
    }
    async fn write_view(
        &self,
        _: Request<WriteViewRequest>,
    ) -> Result<Response<WriteViewResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn get_op_heads(
        &self,
        _: Request<GetOpHeadsRequest>,
    ) -> Result<Response<GetOpHeadsResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn update_op_heads(
        &self,
        _: Request<UpdateOpHeadsRequest>,
    ) -> Result<Response<UpdateOpHeadsResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn reconcile_op_heads(
        &self,
        _: Request<ReconcileOpHeadsRequest>,
    ) -> Result<Response<ReconcileOpHeadsResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn publish_operation(
        &self,
        _: Request<PublishOperationRequest>,
    ) -> Result<Response<PublishOperationResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
}

async fn spawn_batch_upstream(svc: BatchUpstream) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming =
        tonic::transport::server::TcpIncoming::from_listener(listener, true, None).unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(
                BackendServiceServer::new(svc.clone())
                    .max_decoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES)
                    .max_encoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES),
            )
            .add_service(
                OpStoreServiceServer::new(svc)
                    .max_decoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES)
                    .max_encoding_message_size(jj_server_common::MAX_GRPC_MESSAGE_BYTES),
            )
            .serve_with_incoming(incoming),
    );
    format!("http://{addr}")
}

#[tokio::test]
async fn daemon_write_files_and_batch_write_cache_safely_and_skip_commits() {
    let upstream = BatchUpstream::default();
    let url = spawn_batch_upstream(upstream.clone()).await;
    let cache = Arc::new(TwoTierCache::new_ram_only(64 * 1024 * 1024));
    let proxy = DaemonProxy::new(Arc::clone(&cache), Arc::new(UpstreamPool::new(None)), None);
    let auth = Some("Bearer tok-1");

    // 1. Permission-denied WriteFiles must not cache anything.
    upstream.deny_writes.store(true, Ordering::SeqCst);
    let err = BackendService::write_files(
        &proxy,
        req_with_upstream(
            WriteFilesRequest {
                project_id: "proj-1".to_string(),
                files: vec![WriteFileItem {
                    content: b"secret".to_vec(),
                    path: "a.txt".to_string(),
                    expected_file_id: None,
                }],
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
    assert_eq!(cache.stats().write_through_objects, 0);
    let read_denied_err = match BackendService::read_file(
        &proxy,
        req_with_upstream(
            ReadFileRequest {
                project_id: "proj-1".to_string(),
                file_id: sha1_20(b"secret"),
                offset: 0,
                max_bytes: 0,
                path: "a.txt".to_string(),
            },
            &url,
            auth,
        ),
    )
    .await
    {
        Ok(_) => panic!("denied WriteFiles blob must not be cached"),
        Err(err) => err,
    };
    assert_eq!(read_denied_err.code(), tonic::Code::NotFound);
    assert_eq!(upstream.read_file_calls.load(Ordering::SeqCst), 1);

    // 2. Successful WriteFiles populates cache so ReadFile hits locally without upstream RPC.
    upstream.deny_writes.store(false, Ordering::SeqCst);
    let wf_resp = BackendService::write_files(
        &proxy,
        req_with_upstream(
            WriteFilesRequest {
                project_id: "proj-1".to_string(),
                files: vec![WriteFileItem {
                    content: b"file-one".to_vec(),
                    path: "one.txt".to_string(),
                    expected_file_id: None,
                }],
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    let file_id = wf_resp.file_ids[0].clone();

    let mut stream = BackendService::read_file(
        &proxy,
        req_with_upstream(
            ReadFileRequest {
                project_id: "proj-1".to_string(),
                file_id: file_id.clone(),
                offset: 0,
                max_bytes: 0,
                path: "one.txt".to_string(),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    let mut read_bytes = Vec::new();
    while let Some(frame) = stream.next().await {
        read_bytes.extend_from_slice(&frame.unwrap().chunk);
    }
    assert_eq!(read_bytes, b"file-one");
    assert_eq!(upstream.read_file_calls.load(Ordering::SeqCst), 1);

    // 2b. Permission-denied BatchWrite must not cache files, symlinks, trees, views, or ops
    //     (checked after caller auth is verified so reads inspect L1 directly).
    upstream.deny_writes.store(true, Ordering::SeqCst);
    let denied_batch_bytes = b"secret-batch".to_vec();
    let denied_batch_file_id = sha1_20(&denied_batch_bytes);
    let denied_sym_target = "secret-target".to_string();
    let denied_sym_id = sha1_20(denied_sym_target.as_bytes());
    let err = BackendService::batch_write(
        &proxy,
        req_with_upstream(
            BatchWriteRequest {
                project_id: "proj-1".to_string(),
                files: vec![WriteFileItem {
                    content: denied_batch_bytes,
                    path: "denied.txt".to_string(),
                    expected_file_id: None,
                }],
                symlinks: vec![BatchSymlinkItem {
                    target: denied_sym_target,
                    path: "denied-lnk".to_string(),
                    expected_symlink_id: None,
                }],
                trees: vec![BatchTreeItem {
                    path: String::new(),
                    entries: vec![TreeEntry {
                        name: "denied.txt".to_string(),
                        value: Some(TreeValue {
                            value: Some(tree_value::Value::File(File {
                                id: denied_batch_file_id.clone(),
                                executable: false,
                                copy_id: Vec::new(),
                                size_bytes: None,
                            })),
                        }),
                        ..Default::default()
                    }],
                    expected_tree_id: None,
                }],
                commits: Vec::new(),
                publish: Some(BatchPublishOperation {
                    repo_id: "repo-1".to_string(),
                    view: Some(View {
                        head_ids: vec![vec![0x61; 20]],
                        wc_commit_ids: HashMap::new(),
                        local_bookmarks: HashMap::new(),
                        remote_bookmarks: HashMap::new(),
                    }),
                    operation: Some(Operation {
                        view_id: Vec::new(),
                        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                        metadata: Some(OperationMetadata::default()),
                        commit_predecessors: Vec::new(),
                        commit_predecessors_set: true,
                    }),
                    old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                }),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
    assert_eq!(cache.stats().write_through_objects, 1);
    let read_denied_batch_file = match BackendService::read_file(
        &proxy,
        req_with_upstream(
            ReadFileRequest {
                project_id: "proj-1".to_string(),
                file_id: denied_batch_file_id,
                offset: 0,
                max_bytes: 0,
                path: "denied.txt".to_string(),
            },
            &url,
            auth,
        ),
    )
    .await
    {
        Ok(_) => panic!("denied BatchWrite file must not be cached"),
        Err(err) => err,
    };
    assert_eq!(read_denied_batch_file.code(), tonic::Code::NotFound);
    assert_eq!(upstream.read_file_calls.load(Ordering::SeqCst), 2);
    let read_denied_batch_sym = BackendService::read_symlink(
        &proxy,
        req_with_upstream(
            ReadSymlinkRequest {
                project_id: "proj-1".to_string(),
                symlink_id: denied_sym_id,
                path: "denied-lnk".to_string(),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(read_denied_batch_sym.code(), tonic::Code::NotFound);
    assert_eq!(upstream.read_symlink_calls.load(Ordering::SeqCst), 1);

    // 3. BatchWrite caches files, symlinks, size-complete trees, views, and operations,
    //    but skips caching commits so ReadCommit fetches the server-stamped commit.
    upstream.deny_writes.store(false, Ordering::SeqCst);
    let f2_content = b"file-two".to_vec();
    let f2_id = sha1_20(&f2_content);
    let bw_resp = BackendService::batch_write(
        &proxy,
        req_with_upstream(
            BatchWriteRequest {
                project_id: "proj-1".to_string(),
                files: vec![WriteFileItem {
                    content: f2_content,
                    path: "two.txt".to_string(),
                    expected_file_id: None,
                }],
                symlinks: vec![BatchSymlinkItem {
                    target: "one.txt".to_string(),
                    path: "lnk".to_string(),
                    expected_symlink_id: None,
                }],
                trees: vec![BatchTreeItem {
                    path: String::new(),
                    entries: vec![TreeEntry {
                        name: "two.txt".to_string(),
                        value: Some(TreeValue {
                            value: Some(tree_value::Value::File(File {
                                id: f2_id,
                                executable: false,
                                copy_id: Vec::new(),
                                size_bytes: None,
                            })),
                        }),
                        ..Default::default()
                    }],
                    expected_tree_id: None,
                }],
                commits: vec![BatchCommitItem {
                    commit: Some(Commit {
                        commit_id: Vec::new(),
                        change_id: vec![0x11; 16],
                        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
                        root_tree_id: vec![vec![0x40; 20]],
                        description: "c1".to_string(),
                        ..Default::default()
                    }),
                }],
                publish: Some(BatchPublishOperation {
                    repo_id: "repo-1".to_string(),
                    view: Some(View {
                        head_ids: vec![vec![0x62; 20], vec![0x60; 20], vec![0x62; 20]],
                        wc_commit_ids: HashMap::new(),
                        local_bookmarks: HashMap::new(),
                        remote_bookmarks: HashMap::new(),
                    }),
                    operation: Some(Operation {
                        view_id: Vec::new(),
                        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                        metadata: Some(OperationMetadata::default()),
                        commit_predecessors: Vec::new(),
                        commit_predecessors_set: true,
                    }),
                    old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                }),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap()
    .into_inner();

    // Symlink, tree, view, and operation all hit cache (0 upstream reads).
    let sym = BackendService::read_symlink(
        &proxy,
        req_with_upstream(
            ReadSymlinkRequest {
                project_id: "proj-1".to_string(),
                symlink_id: bw_resp.symlink_ids[0].clone(),
                path: "lnk".to_string(),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(sym.target, "one.txt");
    assert_eq!(upstream.read_symlink_calls.load(Ordering::SeqCst), 1);

    let tree = BackendService::read_tree(
        &proxy,
        req_with_upstream(
            ReadTreeRequest {
                project_id: "proj-1".to_string(),
                tree_id: bw_resp.tree_ids[0].clone(),
                path: String::new(),
                page_size: 0,
                page_token: String::new(),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(tree.entries.len(), 1);
    assert_eq!(upstream.read_tree_calls.load(Ordering::SeqCst), 0);

    let pub_resp = bw_resp.publish.unwrap();
    // The daemon caches the view with `head_ids` sorted and deduplicated, as the server
    // stores it.
    let cached_view = OpStoreService::read_view(
        &proxy,
        req_with_upstream(
            ReadViewRequest {
                repo_id: "repo-1".to_string(),
                view_id: pub_resp.view_id.clone(),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap()
    .into_inner()
    .view
    .expect("BatchWrite caches the published view");
    assert_eq!(upstream.read_view_calls.load(Ordering::SeqCst), 0);
    assert_eq!(cached_view.head_ids, vec![vec![0x60; 20], vec![0x62; 20]]);

    let _ = OpStoreService::read_operation(
        &proxy,
        req_with_upstream(
            ReadOperationRequest {
                repo_id: "repo-1".to_string(),
                operation_id: pub_resp.operation_id.clone(),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap();
    assert_eq!(upstream.read_op_calls.load(Ordering::SeqCst), 0);

    // Commit was NOT cached on write, so ReadCommit fetches the server-stamped copy.
    let commit = BackendService::read_commit(
        &proxy,
        req_with_upstream(
            ReadCommitRequest {
                project_id: "proj-1".to_string(),
                commit_id: bw_resp.commit_ids[0].clone(),
            },
            &url,
            auth,
        ),
    )
    .await
    .unwrap()
    .into_inner()
    .commit
    .unwrap();
    assert_eq!(upstream.read_commit_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        commit.external_ids.get("actor-sub").map(Vec::as_slice),
        Some(b"server-stamped".as_slice())
    );
}

#[tokio::test]
async fn daemon_batch_write_gates_pre_call_cache_clones_on_caps_and_cache_limits() {
    let upstream = BatchUpstream::default();
    let url = spawn_batch_upstream(upstream.clone()).await;

    // 1. Combined file + symlink bytes exceeding MAX_BATCH_FILE_BYTES skips write-through
    //    caching for files, symlinks, trees, views, and operations.
    let cache = Arc::new(TwoTierCache::new_ram_only(64 * 1024 * 1024));
    let proxy = DaemonProxy::new(Arc::clone(&cache), Arc::new(UpstreamPool::new(None)), None);
    let half_plus = jj_server_common::MAX_BATCH_FILE_BYTES / 2 + 1;
    let big_file = vec![b'f'; half_plus];
    let big_file_id = sha1_20(&big_file);
    let big_sym = "s".repeat(half_plus);
    let resp = BackendService::batch_write(
        &proxy,
        req_with_upstream(
            BatchWriteRequest {
                project_id: "proj-cap".to_string(),
                files: vec![WriteFileItem {
                    content: big_file,
                    path: "big.bin".to_string(),
                    expected_file_id: None,
                }],
                symlinks: vec![BatchSymlinkItem {
                    target: big_sym,
                    path: "big-lnk".to_string(),
                    expected_symlink_id: None,
                }],
                trees: vec![BatchTreeItem {
                    path: String::new(),
                    entries: vec![TreeEntry {
                        name: "big.bin".to_string(),
                        value: Some(TreeValue {
                            value: Some(tree_value::Value::File(File {
                                id: big_file_id,
                                executable: false,
                                copy_id: Vec::new(),
                                size_bytes: None,
                            })),
                        }),
                        ..Default::default()
                    }],
                    expected_tree_id: None,
                }],
                commits: Vec::new(),
                publish: Some(BatchPublishOperation {
                    repo_id: "repo-cap".to_string(),
                    view: Some(View {
                        head_ids: vec![vec![0x11; 20]],
                        wc_commit_ids: HashMap::new(),
                        local_bookmarks: HashMap::new(),
                        remote_bookmarks: HashMap::new(),
                    }),
                    operation: Some(Operation {
                        view_id: Vec::new(),
                        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                        metadata: Some(OperationMetadata::default()),
                        commit_predecessors: Vec::new(),
                        commit_predecessors_set: true,
                    }),
                    old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                }),
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(cache.stats().write_through_objects, 0);
    let pub_res = resp.publish.unwrap();
    let err = OpStoreService::read_view(
        &proxy,
        req_with_upstream(
            ReadViewRequest {
                repo_id: "repo-cap".to_string(),
                view_id: pub_res.view_id,
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
    assert_eq!(upstream.read_view_calls.load(Ordering::SeqCst), 1);

    // 2. Per-tree and cumulative tree byte caps skip oversized and over-budget trees while
    //    still caching trees within budget.
    let small_entry_a = TreeEntry {
        name: "a".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::SymlinkId(vec![0x22; 20])),
        }),
        ..Default::default()
    };
    let small_entry_b = TreeEntry {
        name: "b".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::SymlinkId(vec![0x23; 20])),
        }),
        ..Default::default()
    };
    let big_entry = TreeEntry {
        name: "b".repeat(200),
        value: Some(TreeValue {
            value: Some(tree_value::Value::SymlinkId(vec![0x33; 20])),
        }),
        ..Default::default()
    };
    let tree_cache = Arc::new(TwoTierCache::new_ram_only(8 * 1024 * 1024));
    // Each single-entry small tree encodes to ~55 bytes; cap at 90 bytes so tree 0 fits,
    // tree 1 (same size, distinct id) pushes cumulative bytes over 90, and tree 2 exceeds 90
    // individually.
    let tree_proxy = DaemonProxy::new_with_tree_limits(
        Arc::clone(&tree_cache),
        Arc::new(UpstreamPool::new(None)),
        None,
        100,
        90,
    );
    let bw = BackendService::batch_write(
        &tree_proxy,
        req_with_upstream(
            BatchWriteRequest {
                project_id: "proj-tree".to_string(),
                files: Vec::new(),
                symlinks: Vec::new(),
                trees: vec![
                    BatchTreeItem {
                        path: "t0".to_string(),
                        entries: vec![small_entry_a],
                        expected_tree_id: None,
                    },
                    BatchTreeItem {
                        path: "t1".to_string(),
                        entries: vec![small_entry_b],
                        expected_tree_id: None,
                    },
                    BatchTreeItem {
                        path: "t2".to_string(),
                        entries: vec![big_entry],
                        expected_tree_id: None,
                    },
                ],
                commits: Vec::new(),
                publish: None,
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    // Tree 0 hits cache; trees 1 and 2 were skipped before cloning and miss to upstream.
    let t0 = BackendService::read_tree(
        &tree_proxy,
        req_with_upstream(
            ReadTreeRequest {
                project_id: "proj-tree".to_string(),
                tree_id: bw.tree_ids[0].clone(),
                path: String::new(),
                page_size: 0,
                page_token: String::new(),
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(t0.entries.len(), 1);
    assert_eq!(upstream.read_tree_calls.load(Ordering::SeqCst), 0);

    for skipped_id in [&bw.tree_ids[1], &bw.tree_ids[2]] {
        let err = BackendService::read_tree(
            &tree_proxy,
            req_with_upstream(
                ReadTreeRequest {
                    project_id: "proj-tree".to_string(),
                    tree_id: skipped_id.clone(),
                    path: String::new(),
                    page_size: 0,
                    page_token: String::new(),
                },
                &url,
                None,
            ),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound);
    }
    assert_eq!(upstream.read_tree_calls.load(Ordering::SeqCst), 2);

    // 3. Caching disabled (0-byte RAM-only cache) proxies BatchWrite cleanly with no writes.
    let disabled_cache = Arc::new(TwoTierCache::new_ram_only(0));
    let disabled_proxy = DaemonProxy::new(
        Arc::clone(&disabled_cache),
        Arc::new(UpstreamPool::new(None)),
        None,
    );
    let _ = BackendService::batch_write(
        &disabled_proxy,
        req_with_upstream(
            BatchWriteRequest {
                project_id: "proj-off".to_string(),
                files: vec![WriteFileItem {
                    content: b"off".to_vec(),
                    path: "off.txt".to_string(),
                    expected_file_id: None,
                }],
                symlinks: vec![BatchSymlinkItem {
                    target: "t".to_string(),
                    path: "l".to_string(),
                    expected_symlink_id: None,
                }],
                trees: Vec::new(),
                commits: Vec::new(),
                publish: Some(BatchPublishOperation {
                    repo_id: "repo-off".to_string(),
                    view: Some(View {
                        head_ids: vec![vec![0x11; 20]],
                        wc_commit_ids: HashMap::new(),
                        local_bookmarks: HashMap::new(),
                        remote_bookmarks: HashMap::new(),
                    }),
                    operation: Some(Operation {
                        view_id: Vec::new(),
                        parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                        metadata: Some(OperationMetadata::default()),
                        commit_predecessors: Vec::new(),
                        commit_predecessors_set: true,
                    }),
                    old_op_head_ids: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                }),
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap();
    assert_eq!(disabled_cache.stats().write_through_objects, 0);
}

#[tokio::test]
async fn daemon_batch_write_legacy_tree_digest_guard_prevents_cache_poisoning() {
    use std::sync::Mutex;

    use prost::Message as _;

    use crate::cache::{CacheScope, ObjectKind};

    #[derive(Clone, Default)]
    struct LegacyBatchUpstream {
        strip_legacy_fields: Arc<AtomicBool>,
        read_tree_calls: Arc<AtomicUsize>,
        files: Arc<Mutex<HashMap<Vec<u8>, u64>>>,
        trees: Arc<Mutex<HashMap<Vec<u8>, Vec<TreeEntry>>>>,
    }

    #[tonic::async_trait]
    impl BackendService for LegacyBatchUpstream {
        type ReadFileStream =
            Pin<Box<dyn Stream<Item = Result<ReadFileResponse, Status>> + Send + 'static>>;

        async fn register_project(
            &self,
            _: Request<RegisterProjectRequest>,
        ) -> Result<Response<RegisterProjectResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn register_repository(
            &self,
            _: Request<RegisterRepositoryRequest>,
        ) -> Result<Response<RegisterRepositoryResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn delete_repository(
            &self,
            _: Request<DeleteRepositoryRequest>,
        ) -> Result<Response<DeleteRepositoryResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn read_commit(
            &self,
            _: Request<ReadCommitRequest>,
        ) -> Result<Response<ReadCommitResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn write_commit(
            &self,
            _: Request<WriteCommitRequest>,
        ) -> Result<Response<WriteCommitResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn list_commits(
            &self,
            _: Request<ListCommitsRequest>,
        ) -> Result<Response<ListCommitsResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn resolve_commit_prefix(
            &self,
            _: Request<ResolveCommitPrefixRequest>,
        ) -> Result<Response<ResolveCommitPrefixResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn resolve_change_prefix(
            &self,
            _: Request<ResolveChangePrefixRequest>,
        ) -> Result<Response<ResolveChangePrefixResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn read_tree(
            &self,
            request: Request<ReadTreeRequest>,
        ) -> Result<Response<ReadTreeResponse>, Status> {
            self.read_tree_calls.fetch_add(1, Ordering::SeqCst);
            let req = request.into_inner();
            let entries = self
                .trees
                .lock()
                .unwrap()
                .get(&req.tree_id)
                .cloned()
                .ok_or_else(|| Status::not_found("tree not found"))?;
            Ok(Response::new(ReadTreeResponse {
                tree_id: req.tree_id,
                entries,
                next_page_token: String::new(),
            }))
        }
        async fn write_tree(
            &self,
            _: Request<WriteTreeRequest>,
        ) -> Result<Response<WriteTreeResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn read_file(
            &self,
            _: Request<ReadFileRequest>,
        ) -> Result<Response<Self::ReadFileStream>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn write_file(
            &self,
            _: Request<WriteFileRequest>,
        ) -> Result<Response<WriteFileResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn write_file_stream(
            &self,
            _: Request<Streaming<WriteFileChunk>>,
        ) -> Result<Response<WriteFileResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn read_symlink(
            &self,
            _: Request<ReadSymlinkRequest>,
        ) -> Result<Response<ReadSymlinkResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn write_symlink(
            &self,
            _: Request<WriteSymlinkRequest>,
        ) -> Result<Response<WriteSymlinkResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn write_files(
            &self,
            _: Request<WriteFilesRequest>,
        ) -> Result<Response<WriteFilesResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn batch_write(
            &self,
            request: Request<BatchWriteRequest>,
        ) -> Result<Response<BatchWriteResponse>, Status> {
            let req = request.into_inner();
            let mut file_ids = Vec::with_capacity(req.files.len());
            {
                let mut files = self.files.lock().unwrap();
                for f in &req.files {
                    let id = sha1_20(&f.content);
                    files.insert(id.clone(), f.content.len() as u64);
                    file_ids.push(id);
                }
            }
            let strip = self.strip_legacy_fields.load(Ordering::SeqCst);
            let mut tree_ids = Vec::with_capacity(req.trees.len());
            for item in req.trees {
                let mut entries = item.entries;
                entries.sort_by(|a, b| a.name.as_bytes().cmp(b.name.as_bytes()));
                if strip {
                    for entry in &mut entries {
                        entry.raw_git_mode = None;
                        entry.raw_git_order = None;
                    }
                }
                {
                    let files = self.files.lock().unwrap();
                    for entry in &mut entries {
                        if let Some(tree_value::Value::File(f)) =
                            entry.value.as_mut().and_then(|v| v.value.as_mut())
                            && let Some(&sz) = files.get(&f.id)
                        {
                            f.size_bytes = Some(sz);
                        }
                    }
                }
                let tid = git_tree_id(&entries);
                self.trees
                    .lock()
                    .unwrap()
                    .entry(tid.clone())
                    .or_insert(entries);
                tree_ids.push(tid);
            }
            Ok(Response::new(BatchWriteResponse {
                file_ids,
                symlink_ids: Vec::new(),
                tree_ids,
                commit_ids: Vec::new(),
                publish: None,
            }))
        }
    }

    let upstream = LegacyBatchUpstream::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming =
        tonic::transport::server::TcpIncoming::from_listener(listener, true, None).unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(BackendServiceServer::new(upstream.clone()))
            .serve_with_incoming(incoming),
    );

    let dir = tempfile::tempdir().unwrap();
    let cache = Arc::new(TwoTierCache::new(dir.path().to_path_buf(), 64 * 1024 * 1024).unwrap());
    let proxy = DaemonProxy::new(Arc::clone(&cache), Arc::new(UpstreamPool::new(None)), None);
    let scope = CacheScope::new(&url, "proj-legacy");

    let file_entry =
        |name: &str, id: &[u8], raw_git_mode: Option<&str>, raw_git_order: Option<u32>| TreeEntry {
            name: name.to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: id.to_vec(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: None,
                })),
            }),
            raw_git_mode: raw_git_mode.map(ToOwned::to_owned),
            raw_git_order,
        };

    let fa = b"batch-a".to_vec();
    let fb = b"batch-b".to_vec();
    let fc = b"batch-c".to_vec();
    let fd = b"batch-d".to_vec();
    let fe = b"batch-e".to_vec();
    let fa_id = sha1_20(&fa);
    let fb_id = sha1_20(&fb);
    let fc_id = sha1_20(&fc);
    let fd_id = sha1_20(&fd);
    let fe_id = sha1_20(&fe);

    // 1. Older server strips legacy tags and returns H_canonical: BatchWrite must not poison L1/L2.
    upstream.strip_legacy_fields.store(true, Ordering::SeqCst);
    let h_a_canonical = git_tree_id(&[file_entry("a.txt", &fa_id, None, None)]);
    let h_ab_canonical = git_tree_id(&[
        file_entry("a.txt", &fa_id, None, None),
        file_entry("b.txt", &fb_id, None, None),
    ]);
    let bw_old = BackendService::batch_write(
        &proxy,
        req_with_upstream(
            BatchWriteRequest {
                project_id: "proj-legacy".to_string(),
                files: vec![
                    WriteFileItem {
                        content: fa,
                        path: "a.txt".to_string(),
                        expected_file_id: None,
                    },
                    WriteFileItem {
                        content: fb,
                        path: "b.txt".to_string(),
                        expected_file_id: None,
                    },
                ],
                symlinks: Vec::new(),
                trees: vec![
                    BatchTreeItem {
                        path: String::new(),
                        entries: vec![file_entry("a.txt", &fa_id, Some("100664"), None)],
                        expected_tree_id: None,
                    },
                    BatchTreeItem {
                        path: String::new(),
                        entries: vec![
                            file_entry("a.txt", &fa_id, None, Some(1)),
                            file_entry("b.txt", &fb_id, None, Some(0)),
                        ],
                        expected_tree_id: None,
                    },
                ],
                commits: Vec::new(),
                publish: None,
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(
        bw_old.tree_ids,
        vec![h_a_canonical.clone(), h_ab_canonical.clone()]
    );
    for tid in [&h_a_canonical, &h_ab_canonical] {
        assert!(!cache.is_authorized(&scope, ObjectKind::Tree, tid));
        assert!(
            !cache
                .object_path(&scope, ObjectKind::Tree, tid)
                .unwrap()
                .exists()
        );
    }

    // Fetch canonical H_a_canonical via ReadTree (populates L1 and L2 cleanly), then resend
    // legacy BatchWrite returning H_a_canonical and confirm neither tier is overwritten.
    let fetched = BackendService::read_tree(
        &proxy,
        req_with_upstream(
            ReadTreeRequest {
                project_id: "proj-legacy".to_string(),
                path: String::new(),
                tree_id: h_a_canonical.clone(),
                page_size: 0,
                page_token: String::new(),
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(upstream.read_tree_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fetched.entries[0].raw_git_mode, None);

    let _ = BackendService::batch_write(
        &proxy,
        req_with_upstream(
            BatchWriteRequest {
                project_id: "proj-legacy".to_string(),
                files: Vec::new(),
                symlinks: Vec::new(),
                trees: vec![BatchTreeItem {
                    path: String::new(),
                    entries: vec![file_entry("a.txt", &fa_id, Some("100664"), None)],
                    expected_tree_id: None,
                }],
                commits: Vec::new(),
                publish: None,
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap();
    let cached_after = BackendService::read_tree(
        &proxy,
        req_with_upstream(
            ReadTreeRequest {
                project_id: "proj-legacy".to_string(),
                path: String::new(),
                tree_id: h_a_canonical.clone(),
                page_size: 0,
                page_token: String::new(),
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(upstream.read_tree_calls.load(Ordering::SeqCst), 1);
    assert_eq!(cached_after.entries[0].raw_git_mode, None);
    let l2_canon = ReadTreeResponse::decode(
        std::fs::read(
            cache
                .object_path(&scope, ObjectKind::Tree, &h_a_canonical)
                .unwrap(),
        )
        .unwrap()
        .as_slice(),
    )
    .unwrap();
    assert_eq!(l2_canon.entries[0].raw_git_mode, None);

    // 2. Mixed batch with [legacy_tree, canonical_tree] returning the same H_canonical on an
    //    older server skips the legacy entry and still caches the canonical entry cleanly.
    let h_c_canonical = git_tree_id(&[file_entry("c.txt", &fc_id, None, None)]);
    let bw_mixed = BackendService::batch_write(
        &proxy,
        req_with_upstream(
            BatchWriteRequest {
                project_id: "proj-legacy".to_string(),
                files: vec![WriteFileItem {
                    content: fc,
                    path: "c.txt".to_string(),
                    expected_file_id: None,
                }],
                symlinks: Vec::new(),
                trees: vec![
                    BatchTreeItem {
                        path: String::new(),
                        entries: vec![file_entry("c.txt", &fc_id, Some("100664"), None)],
                        expected_tree_id: None,
                    },
                    BatchTreeItem {
                        path: String::new(),
                        entries: vec![file_entry("c.txt", &fc_id, None, None)],
                        expected_tree_id: None,
                    },
                ],
                commits: Vec::new(),
                publish: None,
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(
        bw_mixed.tree_ids,
        vec![h_c_canonical.clone(), h_c_canonical.clone()]
    );
    let cached_c = BackendService::read_tree(
        &proxy,
        req_with_upstream(
            ReadTreeRequest {
                project_id: "proj-legacy".to_string(),
                path: String::new(),
                tree_id: h_c_canonical,
                page_size: 0,
                page_token: String::new(),
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(upstream.read_tree_calls.load(Ordering::SeqCst), 1);
    assert_eq!(cached_c.entries[0].raw_git_mode, None);

    // 2b. Reverse order `[canonical_tree, legacy_tree]` returning the same H_canonical on an
    //     older server caches the canonical tree and ensures the trailing legacy tree does not
    //     overwrite L1 or L2.
    let ff = b"batch-f".to_vec();
    let ff_id = sha1_20(&ff);
    let h_f_canonical = git_tree_id(&[file_entry("f.txt", &ff_id, None, None)]);
    let wt_before_rev = cache.stats().write_through_objects;
    let bw_rev = BackendService::batch_write(
        &proxy,
        req_with_upstream(
            BatchWriteRequest {
                project_id: "proj-legacy".to_string(),
                files: vec![WriteFileItem {
                    content: ff,
                    path: "f.txt".to_string(),
                    expected_file_id: None,
                }],
                symlinks: Vec::new(),
                trees: vec![
                    BatchTreeItem {
                        path: String::new(),
                        entries: vec![file_entry("f.txt", &ff_id, None, None)],
                        expected_tree_id: None,
                    },
                    BatchTreeItem {
                        path: String::new(),
                        entries: vec![file_entry("f.txt", &ff_id, Some("100664"), None)],
                        expected_tree_id: None,
                    },
                ],
                commits: Vec::new(),
                publish: None,
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(
        bw_rev.tree_ids,
        vec![h_f_canonical.clone(), h_f_canonical.clone()]
    );
    // Exactly 1 file + 1 canonical tree written through (trailing legacy tree skipped).
    assert_eq!(cache.stats().write_through_objects, wt_before_rev + 2);
    let cached_f = BackendService::read_tree(
        &proxy,
        req_with_upstream(
            ReadTreeRequest {
                project_id: "proj-legacy".to_string(),
                path: String::new(),
                tree_id: h_f_canonical.clone(),
                page_size: 0,
                page_token: String::new(),
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(upstream.read_tree_calls.load(Ordering::SeqCst), 1);
    assert_eq!(cached_f.entries[0].raw_git_mode, None);
    let l2_f = ReadTreeResponse::decode(
        std::fs::read(
            cache
                .object_path(&scope, ObjectKind::Tree, &h_f_canonical)
                .unwrap(),
        )
        .unwrap()
        .as_slice(),
    )
    .unwrap();
    assert_eq!(l2_f.entries[0].raw_git_mode, None);

    // 2c. Repeated identical non-legacy uncacheable trees (referencing a file whose size is not
    //     cached locally) hit `TreeCacheWriteOutcome::SkippedOther`, deduplicate via `seen`, and
    //     leave both L1 and L2 unpopulated until a subsequent `ReadTree`.
    let uncached_file_id = sha1_20(b"not-written-to-daemon-cache");
    let uncacheable_entries = vec![file_entry("ghost.txt", &uncached_file_id, None, None)];
    let h_uncacheable = git_tree_id(&uncacheable_entries);
    let wt_before_uncacheable = cache.stats().write_through_objects;
    let bw_uncacheable = BackendService::batch_write(
        &proxy,
        req_with_upstream(
            BatchWriteRequest {
                project_id: "proj-legacy".to_string(),
                files: Vec::new(),
                symlinks: Vec::new(),
                trees: vec![
                    BatchTreeItem {
                        path: String::new(),
                        entries: uncacheable_entries.clone(),
                        expected_tree_id: None,
                    },
                    BatchTreeItem {
                        path: String::new(),
                        entries: uncacheable_entries,
                        expected_tree_id: None,
                    },
                ],
                commits: Vec::new(),
                publish: None,
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(
        bw_uncacheable.tree_ids,
        vec![h_uncacheable.clone(), h_uncacheable.clone()]
    );
    assert_eq!(cache.stats().write_through_objects, wt_before_uncacheable);
    assert!(!cache.is_authorized(&scope, ObjectKind::Tree, &h_uncacheable));
    assert!(
        !cache
            .object_path(&scope, ObjectKind::Tree, &h_uncacheable)
            .unwrap()
            .exists()
    );
    let fetched_uncacheable = BackendService::read_tree(
        &proxy,
        req_with_upstream(
            ReadTreeRequest {
                project_id: "proj-legacy".to_string(),
                path: String::new(),
                tree_id: h_uncacheable,
                page_size: 0,
                page_token: String::new(),
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(upstream.read_tree_calls.load(Ordering::SeqCst), 2);
    assert_eq!(fetched_uncacheable.entries[0].name, "ghost.txt");

    // 3. Malformed raw_git_mode / raw_git_order accepted by an older server do not cache.
    let bw_malformed = BackendService::batch_write(
        &proxy,
        req_with_upstream(
            BatchWriteRequest {
                project_id: "proj-legacy".to_string(),
                files: vec![
                    WriteFileItem {
                        content: fd,
                        path: "d.txt".to_string(),
                        expected_file_id: None,
                    },
                    WriteFileItem {
                        content: fe,
                        path: "e.txt".to_string(),
                        expected_file_id: None,
                    },
                ],
                symlinks: Vec::new(),
                trees: vec![
                    BatchTreeItem {
                        path: String::new(),
                        entries: vec![file_entry("d.txt", &fd_id, Some("100644"), None)],
                        expected_tree_id: None,
                    },
                    BatchTreeItem {
                        path: String::new(),
                        entries: vec![file_entry("e.txt", &fe_id, Some("999999"), None)],
                        expected_tree_id: None,
                    },
                    BatchTreeItem {
                        path: String::new(),
                        entries: vec![
                            file_entry("d.txt", &fd_id, None, Some(0)),
                            file_entry("e.txt", &fe_id, None, None),
                        ],
                        expected_tree_id: None,
                    },
                ],
                commits: Vec::new(),
                publish: None,
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    for tid in &bw_malformed.tree_ids {
        assert!(!cache.is_authorized(&scope, ObjectKind::Tree, tid));
        assert!(
            !cache
                .object_path(&scope, ObjectKind::Tree, tid)
                .unwrap()
                .exists()
        );
    }

    // 4. Upgraded server returning H_legacy caches into L1/L2 and round-trips legacy metadata.
    upstream.strip_legacy_fields.store(false, Ordering::SeqCst);
    let legacy_entries = vec![
        file_entry("b.txt", &fb_id, None, Some(0)),
        file_entry("a.txt", &fa_id, Some("100664"), Some(1)),
    ];
    let h_legacy = git_tree_id(&legacy_entries);
    assert_ne!(h_legacy, h_ab_canonical);

    let bw_new = BackendService::batch_write(
        &proxy,
        req_with_upstream(
            BatchWriteRequest {
                project_id: "proj-legacy".to_string(),
                files: Vec::new(),
                symlinks: Vec::new(),
                trees: vec![BatchTreeItem {
                    path: String::new(),
                    entries: legacy_entries,
                    expected_tree_id: None,
                }],
                commits: Vec::new(),
                publish: None,
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(bw_new.tree_ids, vec![h_legacy.clone()]);
    assert!(cache.is_authorized(&scope, ObjectKind::Tree, &h_legacy));

    let read_calls_before = upstream.read_tree_calls.load(Ordering::SeqCst);
    let cached_legacy = BackendService::read_tree(
        &proxy,
        req_with_upstream(
            ReadTreeRequest {
                project_id: "proj-legacy".to_string(),
                path: String::new(),
                tree_id: h_legacy.clone(),
                page_size: 0,
                page_token: String::new(),
            },
            &url,
            None,
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(
        upstream.read_tree_calls.load(Ordering::SeqCst),
        read_calls_before
    );
    assert_eq!(cached_legacy.entries.len(), 2);
    assert_eq!(cached_legacy.entries[0].name, "a.txt");
    assert_eq!(
        cached_legacy.entries[0].raw_git_mode.as_deref(),
        Some("100664")
    );
    assert_eq!(cached_legacy.entries[0].raw_git_order, Some(1));
    assert_eq!(cached_legacy.entries[1].name, "b.txt");
    assert_eq!(cached_legacy.entries[1].raw_git_mode, None);
    assert_eq!(cached_legacy.entries[1].raw_git_order, Some(0));

    let l2_legacy = ReadTreeResponse::decode(
        std::fs::read(
            cache
                .object_path(&scope, ObjectKind::Tree, &h_legacy)
                .unwrap(),
        )
        .unwrap()
        .as_slice(),
    )
    .unwrap();
    assert_eq!(l2_legacy.entries, cached_legacy.entries);
}
