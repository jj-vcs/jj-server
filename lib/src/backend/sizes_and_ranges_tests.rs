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

//! Tests of [`JjServerBackend::read_tree_file_sizes`] and
//! [`JjServerBackend::read_file_range`] against a fake `BackendService` that
//! records the requests it gets.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use futures::StreamExt as _;
use jj_lib::backend::{Backend as _, BackendError, FileId, TreeId};
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo_path::RepoPath;
use jj_server_common::backend::backend_service_server::{BackendService, BackendServiceServer};
use jj_server_common::backend::*;
use sha1::{Digest as _, Sha1};
use tonic::{Request, Response, Status, Streaming};

use super::JjServerBackend;
use super::streaming::{compute_git_tree_hash, tree_from_proto_entries};
use crate::util::{JjServerConfig, run_async};
use crate::write_batcher::WriteBatcher;

/// The chunk size the fake streams files in, as jj-server does.
const CHUNK: usize = 64 << 10;

fn git_blob_id(content: &[u8]) -> Vec<u8> {
    let mut hasher = Sha1::new();
    hasher.update(format!("blob {}\0", content.len()).as_bytes());
    hasher.update(content);
    hasher.finalize().to_vec()
}

fn file_entry(name: &str, content: &[u8], size: Option<u64>) -> TreeEntry {
    TreeEntry {
        name: name.to_owned(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: git_blob_id(content),
                executable: false,
                copy_id: vec![],
                size_bytes: size,
            })),
        }),
        ..Default::default()
    }
}

fn other_entry(name: &str, value: tree_value::Value) -> TreeEntry {
    TreeEntry {
        name: name.to_owned(),
        value: Some(TreeValue { value: Some(value) }),
        ..Default::default()
    }
}

/// The Git tree id of `entries`, as the server would have stored them.
fn tree_id_of(entries: &[TreeEntry]) -> Vec<u8> {
    let tree = tree_from_proto_entries(entries.to_vec()).unwrap();
    compute_git_tree_hash(&tree).unwrap().as_bytes().to_vec()
}

/// Content of a given length that doesn't repeat within a chunk.
fn content_of(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

#[derive(Default)]
struct FakeServer {
    /// Each tree's pages, in order.
    trees: HashMap<Vec<u8>, Vec<Vec<TreeEntry>>>,
    /// The bytes served for each file id. A test may serve other bytes than
    /// the id says, to check what is verified.
    files: HashMap<Vec<u8>, Vec<u8>>,
    /// Holds a `ReadFile` stream after its first chunk until notified.
    hold_after_first_chunk: Option<Arc<tokio::sync::Notify>>,
    read_tree_calls: AtomicUsize,
    /// (file id, offset, max_bytes) of each `ReadFile`.
    read_file_calls: Mutex<Vec<(Vec<u8>, u64, u64)>>,
    /// Bytes sent in `ReadFile` responses.
    bytes_sent: AtomicUsize,
    /// Answers every `ReadFile` with `OUT_OF_RANGE`, as a faulty server might.
    always_out_of_range: bool,
    /// Sends the rest of the file from the offset, ignoring `max_bytes`.
    ignore_max_bytes: bool,
    /// Ends every `ReadFile` stream with this error after the data, as
    /// jj-server does when its blob store finds the object longer than its
    /// record.
    error_after_data: Option<tonic::Code>,
    /// Sends an empty chunk before each chunk.
    empty_chunks: bool,
    /// Fails the next `ReadTree` of a second page, once.
    fail_second_page_once: std::sync::atomic::AtomicBool,
    /// Set when a `ReadFile` response stream is dropped: the client reset or
    /// finished the call.
    stream_dropped: Arc<std::sync::atomic::AtomicBool>,
}

/// A response stream that records when it is dropped.
struct DropFlag<S>(S, Arc<std::sync::atomic::AtomicBool>);

impl<S: futures::Stream + Unpin> futures::Stream for DropFlag<S> {
    type Item = S::Item;
    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        Pin::new(&mut self.0).poll_next(cx)
    }
}

impl<S> Drop for DropFlag<S> {
    fn drop(&mut self) {
        self.1.store(true, Ordering::SeqCst);
    }
}

fn unused<T>() -> Result<Response<T>, Status> {
    Err(Status::unimplemented("not used by these tests"))
}

#[tonic::async_trait]
impl BackendService for FakeServer {
    async fn register_project(
        &self,
        _: Request<RegisterProjectRequest>,
    ) -> Result<Response<RegisterProjectResponse>, Status> {
        unused()
    }
    async fn register_repository(
        &self,
        _: Request<RegisterRepositoryRequest>,
    ) -> Result<Response<RegisterRepositoryResponse>, Status> {
        unused()
    }
    async fn delete_repository(
        &self,
        _: Request<DeleteRepositoryRequest>,
    ) -> Result<Response<DeleteRepositoryResponse>, Status> {
        unused()
    }
    async fn read_commit(
        &self,
        _: Request<ReadCommitRequest>,
    ) -> Result<Response<ReadCommitResponse>, Status> {
        unused()
    }
    async fn write_commit(
        &self,
        _: Request<WriteCommitRequest>,
    ) -> Result<Response<WriteCommitResponse>, Status> {
        unused()
    }
    async fn list_commits(
        &self,
        _: Request<ListCommitsRequest>,
    ) -> Result<Response<ListCommitsResponse>, Status> {
        unused()
    }
    async fn resolve_commit_prefix(
        &self,
        _: Request<ResolveCommitPrefixRequest>,
    ) -> Result<Response<ResolveCommitPrefixResponse>, Status> {
        unused()
    }
    async fn resolve_change_prefix(
        &self,
        _: Request<ResolveChangePrefixRequest>,
    ) -> Result<Response<ResolveChangePrefixResponse>, Status> {
        unused()
    }
    async fn read_tree(
        &self,
        req: Request<ReadTreeRequest>,
    ) -> Result<Response<ReadTreeResponse>, Status> {
        self.read_tree_calls.fetch_add(1, Ordering::SeqCst);
        let req = req.into_inner();
        let pages = self
            .trees
            .get(&req.tree_id)
            .ok_or_else(|| Status::not_found("no such tree"))?;
        let page: usize = if req.page_token.is_empty() {
            0
        } else {
            req.page_token.trim_start_matches('p').parse().unwrap()
        };
        if page == 1 && self.fail_second_page_once.swap(false, Ordering::SeqCst) {
            return Err(Status::permission_denied("page 2 fails once"));
        }
        let next_page_token = if page + 1 < pages.len() {
            format!("p{:06}", page + 1)
        } else {
            String::new()
        };
        Ok(Response::new(ReadTreeResponse {
            tree_id: req.tree_id,
            entries: pages[page].clone(),
            next_page_token,
        }))
    }
    async fn write_tree(
        &self,
        _: Request<WriteTreeRequest>,
    ) -> Result<Response<WriteTreeResponse>, Status> {
        unused()
    }
    type ReadFileStream =
        Pin<Box<dyn futures::Stream<Item = Result<ReadFileResponse, Status>> + Send + 'static>>;
    async fn read_file(
        &self,
        req: Request<ReadFileRequest>,
    ) -> Result<Response<Self::ReadFileStream>, Status> {
        let req = req.into_inner();
        self.read_file_calls
            .lock()
            .unwrap()
            .push((req.file_id.clone(), req.offset, req.max_bytes));
        let content = self
            .files
            .get(&req.file_id)
            .ok_or_else(|| Status::not_found("no such file"))?;
        // As jj-server: an offset past the end is out of range, one at the
        // end gives an empty stream, and max_bytes 0 reads to the end.
        let start = usize::try_from(req.offset).unwrap();
        if start > content.len() || self.always_out_of_range {
            return Err(Status::out_of_range("offset past the end of the file"));
        }
        let end = if req.max_bytes == 0 || self.ignore_max_bytes {
            content.len()
        } else {
            content
                .len()
                .min(start.saturating_add(usize::try_from(req.max_bytes).unwrap()))
        };
        let chunks: Vec<Vec<u8>> = content[start..end]
            .chunks(CHUNK)
            .map(<[u8]>::to_vec)
            .collect();
        self.bytes_sent.fetch_add(end - start, Ordering::SeqCst);
        let hold = self.hold_after_first_chunk.clone();
        let error_after_data = self.error_after_data;
        let empty_chunks = self.empty_chunks;
        let (mut tx, rx) = futures::channel::mpsc::channel(1);
        tokio::spawn(async move {
            use futures::SinkExt as _;
            for (i, chunk) in chunks.into_iter().enumerate() {
                if i == 1
                    && let Some(hold) = &hold
                {
                    hold.notified().await;
                }
                if empty_chunks
                    && tx
                        .send(Ok(ReadFileResponse { chunk: vec![] }))
                        .await
                        .is_err()
                {
                    return;
                }
                if tx.send(Ok(ReadFileResponse { chunk })).await.is_err() {
                    return;
                }
            }
            if let Some(code) = error_after_data {
                tx.send(Err(Status::new(code, "found after the data")))
                    .await
                    .ok();
            }
        });
        Ok(Response::new(Box::pin(DropFlag(
            rx,
            Arc::clone(&self.stream_dropped),
        ))))
    }
    async fn write_file(
        &self,
        _: Request<WriteFileRequest>,
    ) -> Result<Response<WriteFileResponse>, Status> {
        unused()
    }
    async fn write_file_stream(
        &self,
        _: Request<Streaming<WriteFileChunk>>,
    ) -> Result<Response<WriteFileResponse>, Status> {
        unused()
    }
    async fn read_symlink(
        &self,
        _: Request<ReadSymlinkRequest>,
    ) -> Result<Response<ReadSymlinkResponse>, Status> {
        unused()
    }
    async fn write_symlink(
        &self,
        _: Request<WriteSymlinkRequest>,
    ) -> Result<Response<WriteSymlinkResponse>, Status> {
        unused()
    }
    async fn write_files(
        &self,
        _: Request<WriteFilesRequest>,
    ) -> Result<Response<WriteFilesResponse>, Status> {
        unused()
    }
    async fn batch_write(
        &self,
        _: Request<BatchWriteRequest>,
    ) -> Result<Response<BatchWriteResponse>, Status> {
        unused()
    }
}

/// Serves `fake` and returns a backend on it, with the fake to inspect.
fn backend_on(fake: FakeServer) -> (JjServerBackend, Arc<FakeServer>) {
    let fake = Arc::new(fake);
    let service = Arc::clone(&fake);
    let url = run_async(move || async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let incoming = tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
            .map_err(|e| format!("incoming error: {e}"))?;
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(BackendServiceServer::from_arc(service))
                .serve_with_incoming(incoming),
        );
        Ok(format!("http://{addr}"))
    })
    .unwrap();
    let backend = JjServerBackend::from_config(JjServerConfig {
        server_url: url,
        repo_id: "repo-1".to_owned(),
        project_id: Some("proj-1".to_owned()),
    });
    (backend, fake)
}

fn block_on<T>(future: impl Future<Output = T>) -> T {
    futures::executor::block_on(future)
}

/// Reads all of a range, or the error it ends with.
fn read_range(
    backend: &JjServerBackend,
    id: &FileId,
    offset: u64,
    length: Option<u64>,
) -> Result<Vec<u8>, BackendError> {
    read_sized_range(backend, id, offset, length, None)
}

/// [`read_range`], passing the file's `size`.
fn read_sized_range(
    backend: &JjServerBackend,
    id: &FileId,
    offset: u64,
    length: Option<u64>,
    size: Option<u64>,
) -> Result<Vec<u8>, BackendError> {
    block_on(async {
        let mut chunks = backend
            .read_file_range(RepoPath::root(), id, offset, length, size)
            .await?;
        let mut content = vec![];
        while let Some(chunk) = chunks.next().await {
            content.extend_from_slice(&chunk?);
        }
        Ok(content)
    })
}

#[test]
fn test_sizes_come_from_every_page_and_no_file_is_read() {
    let entries: Vec<TreeEntry> = (0..1000)
        .map(|i| {
            let content = content_of(i);
            file_entry(&format!("f{i:04}"), &content, Some(i as u64))
        })
        .collect();
    let tree_id = tree_id_of(&entries);
    let pages = entries.chunks(400).map(<[TreeEntry]>::to_vec).collect();
    let (backend, fake) = backend_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), pages)]),
        ..FakeServer::default()
    });

    let sizes =
        block_on(backend.read_tree_file_sizes(RepoPath::root(), &TreeId::new(tree_id))).unwrap();

    assert_eq!(sizes.len(), 1000);
    for i in 0..1000 {
        assert_eq!(sizes[&FileId::new(git_blob_id(&content_of(i)))], i as u64);
    }
    assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), 3);
    assert!(fake.read_file_calls.lock().unwrap().is_empty());
}

#[test]
fn test_sizes_leave_out_files_without_a_size_and_other_entries() {
    let entries = vec![
        file_entry("a", b"sized", Some(5)),
        file_entry("b", b"unsized", None),
        other_entry("c", tree_value::Value::SymlinkId(git_blob_id(b"a"))),
        other_entry(
            "d",
            tree_value::Value::TreeId(vec![0x11; jj_server_common::TREE_ID_LENGTH]),
        ),
    ];
    let tree_id = tree_id_of(&entries);
    let (backend, _fake) = backend_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), vec![entries])]),
        ..FakeServer::default()
    });

    let sizes =
        block_on(backend.read_tree_file_sizes(RepoPath::root(), &TreeId::new(tree_id))).unwrap();

    assert_eq!(
        sizes,
        HashMap::from([(FileId::new(git_blob_id(b"sized")), 5)])
    );
}

#[test]
fn test_sizes_of_a_missing_tree_are_not_found() {
    let (backend, _fake) = backend_on(FakeServer::default());
    let err = block_on(backend.read_tree_file_sizes(
        RepoPath::root(),
        &TreeId::new(vec![0x42; jj_server_common::TREE_ID_LENGTH]),
    ))
    .unwrap_err();
    assert!(
        matches!(err, BackendError::ObjectNotFound { .. }),
        "{err:?}"
    );
}

/// Sizes are keyed by file id, so the entries must be the tree's: a server
/// that answers with other entries is refused, as `read_tree` refuses it.
#[test]
fn test_sizes_of_entries_that_are_not_the_trees_are_refused() {
    let entries = vec![file_entry("a", b"a", Some(1))];
    let requested = vec![0x42; jj_server_common::TREE_ID_LENGTH];
    let (backend, _fake) = backend_on(FakeServer {
        trees: HashMap::from([(requested.clone(), vec![entries])]),
        ..FakeServer::default()
    });
    let err = block_on(backend.read_tree_file_sizes(RepoPath::root(), &TreeId::new(requested)))
        .unwrap_err();
    assert!(err.to_string().contains("digest mismatch"), "{err}");
}

#[test]
fn test_sizes_of_the_empty_tree_need_no_call() {
    let (backend, fake) = backend_on(FakeServer::default());
    let sizes =
        block_on(backend.read_tree_file_sizes(RepoPath::root(), backend.empty_tree_id())).unwrap();
    assert!(sizes.is_empty());
    assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), 0);
}

/// A historical Git tree, stored with its raw modes and entry order: `a.txt`
/// as `100664` and `b` as `040000`, with `b` first (`treeNotSorted`). Returns
/// the entries as the server stores them and the tree's Git id, hashed from
/// the raw tree.
fn legacy_tree() -> (Vec<TreeEntry>, Vec<u8>) {
    let subtree_id = vec![0x11; jj_server_common::TREE_ID_LENGTH];
    let mut file = file_entry("a.txt", b"sized", Some(5));
    file.raw_git_mode = Some("100664".to_owned());
    file.raw_git_order = Some(1);
    let mut dir = other_entry("b", tree_value::Value::TreeId(subtree_id.clone()));
    dir.raw_git_mode = Some("040000".to_owned());
    dir.raw_git_order = Some(0);

    let mut raw_tree = Vec::new();
    for (mode, name, id) in [
        ("040000", "b", subtree_id),
        ("100664", "a.txt", git_blob_id(b"sized")),
    ] {
        raw_tree.extend_from_slice(format!("{mode} {name}\0").as_bytes());
        raw_tree.extend_from_slice(&id);
    }
    let mut hasher = Sha1::new();
    hasher.update(format!("tree {}\0", raw_tree.len()).as_bytes());
    hasher.update(&raw_tree);
    (vec![file, dir], hasher.finalize().to_vec())
}

/// A historical tree is verified against its raw modes and order, not the
/// canonical ones `Tree` has.
#[test]
fn test_sizes_of_a_legacy_tree_are_returned() {
    let (entries, tree_id) = legacy_tree();
    let (backend, _fake) = backend_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), vec![entries])]),
        ..FakeServer::default()
    });

    let sizes =
        block_on(backend.read_tree_file_sizes(RepoPath::root(), &TreeId::new(tree_id))).unwrap();

    assert_eq!(
        sizes,
        HashMap::from([(FileId::new(git_blob_id(b"sized")), 5)])
    );
}

/// The raw mode is part of the digest: a server that answers with another one
/// is refused.
#[test]
fn test_sizes_of_a_legacy_tree_with_another_raw_mode_are_refused() {
    let (mut entries, tree_id) = legacy_tree();
    entries[0].raw_git_mode = Some("100666".to_owned());
    let (backend, _fake) = backend_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), vec![entries])]),
        ..FakeServer::default()
    });

    let err = block_on(backend.read_tree_file_sizes(RepoPath::root(), &TreeId::new(tree_id)))
        .unwrap_err();

    assert!(err.to_string().contains("digest mismatch"), "{err}");
}

/// A tree written but not yet flushed is answered from the write batcher,
/// with the sizes of the files staged with it.
#[test]
fn test_sizes_of_a_staged_tree_come_from_staged_files() {
    let (backend, fake) = backend_on(FakeServer::default());
    let batcher = Arc::new(WriteBatcher::new(
        backend.server_url.clone(),
        "proj-1",
        "repo-1",
    ));
    let backend = backend.with_write_batcher(batcher);
    let path = RepoPath::from_internal_string("a").unwrap();
    let file_id =
        block_on(backend.write_file(path, &mut futures::io::Cursor::new(b"staged".to_vec())))
            .unwrap();
    let tree = jj_lib::backend::Tree::from_sorted_entries(vec![(
        path.components().next().unwrap().to_owned(),
        jj_lib::backend::TreeValue::File {
            id: file_id.clone(),
            executable: false,
            copy_id: jj_lib::backend::CopyId::placeholder(),
        },
    )]);
    let tree_id = block_on(backend.write_tree(RepoPath::root(), &tree)).unwrap();

    let sizes = block_on(backend.read_tree_file_sizes(RepoPath::root(), &tree_id)).unwrap();

    assert_eq!(sizes, HashMap::from([(file_id, 6)]));
    assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), 0);
}

fn file_server(content: &[u8]) -> (JjServerBackend, Arc<FakeServer>, FileId) {
    let id = git_blob_id(content);
    let (backend, fake) = backend_on(FakeServer {
        files: HashMap::from([(id.clone(), content.to_vec())]),
        ..FakeServer::default()
    });
    (backend, fake, FileId::new(id))
}

#[test]
fn test_a_range_asks_the_server_for_that_range_only() {
    let content = content_of(10 << 20);
    let (backend, fake, id) = file_server(&content);

    let read = read_range(&backend, &id, 3 << 20, Some(128 << 10)).unwrap();

    assert_eq!(read, &content[3 << 20..(3 << 20) + (128 << 10)]);
    assert_eq!(
        *fake.read_file_calls.lock().unwrap(),
        [(id.to_bytes(), 3 << 20, 128 << 10)]
    );
}

/// A 10 MiB file read in 128 KiB requests costs about 10 MiB from the
/// server, not a download from the start of the file for each request.
#[test]
fn test_reading_a_file_in_ranges_costs_its_size_once() {
    let content = content_of(10 << 20);
    let (backend, fake, id) = file_server(&content);
    let mut read = vec![];
    for offset in (0..content.len() as u64).step_by(128 << 10) {
        read.extend(read_range(&backend, &id, offset, Some(128 << 10)).unwrap());
    }
    assert_eq!(read, content);
    assert!(fake.bytes_sent.load(Ordering::SeqCst) <= 11 << 20);
}

/// The first chunk arrives while the server is still sending: nothing waits
/// for the whole file.
#[test]
fn test_a_range_streams_before_the_server_finishes() {
    let content = content_of(1 << 20);
    let hold = Arc::new(tokio::sync::Notify::new());
    let id = git_blob_id(&content);
    let (backend, _fake) = backend_on(FakeServer {
        files: HashMap::from([(id.clone(), content.clone())]),
        hold_after_first_chunk: Some(Arc::clone(&hold)),
        ..FakeServer::default()
    });
    let id = FileId::new(id);

    // A read that waits for the whole file would wait forever: fail instead.
    let read = within_10_s(move || {
        block_on(async {
            let mut chunks = backend
                .read_file_range(RepoPath::root(), &id, 0, None, None)
                .await
                .unwrap();
            let first = chunks.next().await.unwrap().unwrap();
            // Only now does the server send the rest.
            hold.notify_one();
            let mut read = first;
            while let Some(chunk) = chunks.next().await {
                read.extend_from_slice(&chunk.unwrap());
            }
            read
        })
    });
    assert_eq!(read, content);
}

/// A read of the whole file is checked against its id: different bytes end
/// the stream with an error.
#[test]
fn test_a_whole_read_of_other_bytes_ends_in_an_error() {
    let id = git_blob_id(b"the real content");
    let (backend, _fake) = backend_on(FakeServer {
        files: HashMap::from([(id.clone(), b"other content".to_vec())]),
        ..FakeServer::default()
    });
    let err = read_range(&backend, &FileId::new(id), 0, None).unwrap_err();
    assert!(err.to_string().contains("digest mismatch"), "{err}");
}

#[test]
fn test_a_whole_read_of_the_right_bytes_succeeds() {
    let content = content_of(300 << 10);
    let (backend, _fake, id) = file_server(&content);
    assert_eq!(read_range(&backend, &id, 0, None).unwrap(), content);
}

/// A part of a file can't be checked against the id of the whole file.
#[test]
fn test_a_partial_read_is_not_checked() {
    let id = git_blob_id(b"the real content");
    let (backend, _fake) = backend_on(FakeServer {
        files: HashMap::from([(id.clone(), b"other content".to_vec())]),
        ..FakeServer::default()
    });
    let read = read_range(&backend, &FileId::new(id), 6, Some(4)).unwrap();
    assert_eq!(read, b"cont");
}

#[test]
fn test_a_range_past_the_end_is_empty() {
    let (backend, _fake, id) = file_server(b"short");
    assert_eq!(read_range(&backend, &id, 5, None).unwrap(), b"");
    assert_eq!(read_range(&backend, &id, 100, Some(10)).unwrap(), b"");
}

#[test]
fn test_a_range_of_length_zero_needs_no_call() {
    let (backend, fake, id) = file_server(b"short");
    assert_eq!(read_range(&backend, &id, 1, Some(0)).unwrap(), b"");
    assert!(fake.read_file_calls.lock().unwrap().is_empty());
}

#[test]
fn test_a_range_of_a_missing_file_is_not_found() {
    let (backend, _fake) = backend_on(FakeServer::default());
    let err = block_on(backend.read_file_range(
        RepoPath::root(),
        &FileId::new(git_blob_id(b"missing")),
        0,
        None,
        None,
    ))
    .err()
    .unwrap();
    assert!(
        matches!(err, BackendError::ObjectNotFound { .. }),
        "{err:?}"
    );
}

/// A file written but not yet flushed is read from the write batcher.
#[test]
fn test_a_range_of_a_staged_file_comes_from_the_batcher() {
    let (backend, fake) = backend_on(FakeServer::default());
    let batcher = Arc::new(WriteBatcher::new(
        backend.server_url.clone(),
        "proj-1",
        "repo-1",
    ));
    let backend = backend.with_write_batcher(batcher);
    let id = block_on(backend.write_file(
        RepoPath::from_internal_string("a").unwrap(),
        &mut futures::io::Cursor::new(b"staged content".to_vec()),
    ))
    .unwrap();

    assert_eq!(read_range(&backend, &id, 7, Some(4)).unwrap(), b"cont");
    assert_eq!(
        read_range(&backend, &id, 0, None).unwrap(),
        b"staged content"
    );
    assert_eq!(read_range(&backend, &id, 99, None).unwrap(), b"");
    assert!(fake.read_file_calls.lock().unwrap().is_empty());
}

/// Runs `f` on its own thread and fails if it takes more than 10 s, so that a
/// regression that blocks fails the test instead of hanging it.
fn within_10_s<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        tx.send(f()).ok();
    });
    rx.recv_timeout(std::time::Duration::from_secs(10))
        .expect("did not finish within 10 s")
}

/// A server that answers a whole-file read with `OUT_OF_RANGE` would make any
/// file read as empty: an empty file has its own id, so this is an error.
#[test]
fn test_a_whole_read_answered_out_of_range_is_an_error() {
    let content = b"non-empty content".to_vec();
    let id = git_blob_id(&content);
    let (backend, _fake) = backend_on(FakeServer {
        files: HashMap::from([(id.clone(), content)]),
        always_out_of_range: true,
        ..FakeServer::default()
    });
    let read = read_range(&backend, &FileId::new(id.clone()), 0, None);
    assert!(read.is_err(), "got {read:?}");
    // A range past the end is empty, whatever the file.
    assert_eq!(
        read_range(&backend, &FileId::new(id), 3, Some(4)).unwrap(),
        b""
    );
}

/// A partial read isn't checked against the file id, so its length is the
/// one thing that can be: a server that sends more than asked for (ignoring
/// `max_bytes`) doesn't make the stream longer.
#[test]
fn test_a_range_never_yields_more_than_its_length() {
    let content = content_of(300 << 10);
    let id = git_blob_id(&content);
    let (backend, _fake) = backend_on(FakeServer {
        files: HashMap::from([(id.clone(), content.clone())]),
        ignore_max_bytes: true,
        ..FakeServer::default()
    });
    let id = FileId::new(id);
    assert_eq!(
        read_range(&backend, &id, 10, Some(100)).unwrap(),
        &content[10..110]
    );
    let across_chunks = read_range(&backend, &id, 1, Some(CHUNK as u64 + 5)).unwrap();
    assert_eq!(across_chunks, &content[1..CHUNK + 6]);
}

/// An error the server sends after the range's last byte ends the stream with
/// that error, whether the range stops before the end of the file, ends
/// exactly at it, or has no length.
#[test]
fn test_an_error_after_the_last_byte_of_a_range_ends_it() {
    let content = content_of(300 << 10);
    let id = git_blob_id(&content);
    let (backend, _fake) = backend_on(FakeServer {
        files: HashMap::from([(id.clone(), content.clone())]),
        error_after_data: Some(tonic::Code::DataLoss),
        ..FakeServer::default()
    });
    let id = FileId::new(id);
    let len = content.len() as u64;
    for (offset, length) in [
        (10, Some(100)),
        (0, Some(len)),
        (5, Some(len - 5)),
        (0, None),
    ] {
        let err = read_range(&backend, &id, offset, length).unwrap_err();
        assert!(
            err.to_string().contains("found after the data"),
            "offset {offset}, length {length:?}: {err}"
        );
    }
}

/// Empty chunks from the server are skipped, as some consumers take an empty
/// chunk for the end of the file.
#[test]
fn test_empty_chunks_are_not_passed_on() {
    let content = content_of(300 << 10);
    let id = git_blob_id(&content);
    let (backend, _fake) = backend_on(FakeServer {
        files: HashMap::from([(id.clone(), content.clone())]),
        empty_chunks: true,
        ..FakeServer::default()
    });
    let id = FileId::new(id);
    for (offset, length) in [(0, None), (10, Some(CHUNK as u64 * 2))] {
        let chunks: Vec<Vec<u8>> = block_on(async {
            backend
                .read_file_range(RepoPath::root(), &id, offset, length, None)
                .await
                .unwrap()
                .map(Result::unwrap)
                .collect()
                .await
        });
        assert!(chunks.iter().all(|chunk| !chunk.is_empty()));
        let start = offset as usize;
        let end = length.map_or(content.len(), |length| start + length as usize);
        assert_eq!(chunks.concat(), &content[start..end]);
    }
}

/// Dropping the stream ends the call to the server even while the server is
/// sending nothing, instead of holding it (and, for a whole read, its buffer)
/// until the server sends again.
#[test]
fn test_dropping_the_stream_ends_a_stalled_read() {
    let content = content_of(1 << 20);
    let hold = Arc::new(tokio::sync::Notify::new());
    let id = git_blob_id(&content);
    let (backend, fake) = backend_on(FakeServer {
        files: HashMap::from([(id.clone(), content)]),
        hold_after_first_chunk: Some(Arc::clone(&hold)),
        ..FakeServer::default()
    });
    let id = FileId::new(id);
    block_on(async {
        let mut chunks = backend
            .read_file_range(RepoPath::root(), &id, 0, None, None)
            .await
            .unwrap();
        chunks.next().await.unwrap().unwrap();
        // The caller stops reading; the server never sends the rest.
    });
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    while !fake.stream_dropped.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert!(
        fake.stream_dropped.load(Ordering::SeqCst),
        "the ReadFile call is still open 3 s after its stream was dropped"
    );
}

/// A staged tree's entries carry no sizes from the server: only files staged
/// with it have one. A file the tree shares with the server, or one too large
/// to stage, is left out, as documented.
#[test]
fn test_sizes_of_a_staged_tree_leave_out_files_that_are_not_staged() {
    let (backend, fake) = backend_on(FakeServer::default());
    let batcher = Arc::new(WriteBatcher::new(
        backend.server_url.clone(),
        "proj-1",
        "repo-1",
    ));
    let backend = backend.with_write_batcher(batcher);
    let staged_path = RepoPath::from_internal_string("a").unwrap();
    let staged_id = block_on(backend.write_file(
        staged_path,
        &mut futures::io::Cursor::new(b"staged".to_vec()),
    ))
    .unwrap();
    let on_server_id = FileId::new(git_blob_id(b"already on the server"));
    let file = |id: FileId| jj_lib::backend::TreeValue::File {
        id,
        executable: false,
        copy_id: jj_lib::backend::CopyId::placeholder(),
    };
    let tree = jj_lib::backend::Tree::from_sorted_entries(vec![
        (
            jj_lib::repo_path::RepoPathComponentBuf::new("a").unwrap(),
            file(staged_id.clone()),
        ),
        (
            jj_lib::repo_path::RepoPathComponentBuf::new("b").unwrap(),
            file(on_server_id),
        ),
    ]);
    let tree_id = block_on(backend.write_tree(RepoPath::root(), &tree)).unwrap();

    let sizes = block_on(backend.read_tree_file_sizes(RepoPath::root(), &tree_id)).unwrap();

    assert_eq!(sizes, HashMap::from([(staged_id, 6)]));
    assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), 0);
}

/// A file staged in the write batcher has a known length: it wins over a size
/// the server sends, which can't be checked.
#[test]
fn test_the_length_of_a_staged_file_wins_over_the_servers_size() {
    let entries = vec![file_entry("a", b"staged", Some(999))];
    let tree_id = tree_id_of(&entries);
    let (backend, _fake) = backend_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), vec![entries])]),
        ..FakeServer::default()
    });
    let batcher = Arc::new(WriteBatcher::new(
        backend.server_url.clone(),
        "proj-1",
        "repo-1",
    ));
    let backend = backend.with_write_batcher(batcher);
    let id = block_on(backend.write_file(
        RepoPath::from_internal_string("a").unwrap(),
        &mut futures::io::Cursor::new(b"staged".to_vec()),
    ))
    .unwrap();

    let sizes =
        block_on(backend.read_tree_file_sizes(RepoPath::root(), &TreeId::new(tree_id))).unwrap();

    assert_eq!(sizes, HashMap::from([(id, 6)]));
}

/// A range from offset 0 that ends before its length reached the end of the
/// file: it is the whole file, so it is checked like a whole read, as a file
/// system reading a small file in one request would ask for it.
#[test]
fn test_a_range_from_the_start_to_the_end_is_checked() {
    let id = git_blob_id(b"the real content");
    let (backend, _fake) = backend_on(FakeServer {
        files: HashMap::from([(id.clone(), b"other content".to_vec())]),
        ..FakeServer::default()
    });
    let id = FileId::new(id);
    let err = read_range(&backend, &id, 0, Some(4096)).unwrap_err();
    assert!(err.to_string().contains("digest mismatch"), "{err}");
    // A range that stops before the end can't be checked.
    assert_eq!(read_range(&backend, &id, 0, Some(5)).unwrap(), b"other");
}

#[test]
fn test_a_range_from_the_start_to_the_end_of_the_right_bytes_succeeds() {
    let content = content_of(300 << 10);
    let (backend, _fake, id) = file_server(&content);
    assert_eq!(
        read_range(&backend, &id, 0, Some(1 << 20)).unwrap(),
        content
    );
}

/// Serves `served` as the file whose content is `real`.
fn wrong_file_server(real: &[u8], served: Vec<u8>) -> (JjServerBackend, FileId) {
    let id = git_blob_id(real);
    let (backend, _fake) = backend_on(FakeServer {
        files: HashMap::from([(id.clone(), served)]),
        ..FakeServer::default()
    });
    (backend, FileId::new(id))
}

/// With the size known, every read from 0 that covers it is checked: also one
/// whose length is exactly the size, or far over 512 MiB, which can't be
/// checked without it.
#[test]
fn test_a_sized_read_from_the_start_is_checked_whatever_its_length() {
    let real = content_of(300 << 10);
    let mut served = real.clone();
    served[1000] ^= 0xff;
    let (backend, id) = wrong_file_server(&real, served);
    let size = real.len() as u64;
    for length in [None, Some(size), Some(size + 1), Some(u64::MAX)] {
        let err = read_sized_range(&backend, &id, 0, length, Some(size)).unwrap_err();
        assert!(
            err.to_string().contains("digest mismatch"),
            "length {length:?}: {err}"
        );
    }
    // Without the size, these two are not checked.
    for length in [Some(size), Some(u64::MAX)] {
        assert!(read_range(&backend, &id, 0, length).is_ok(), "{length:?}");
    }
}

#[test]
fn test_a_sized_read_of_the_right_bytes_succeeds() {
    let content = content_of(300 << 10);
    let (backend, _fake, id) = file_server(&content);
    let size = content.len() as u64;
    for length in [None, Some(size), Some(u64::MAX)] {
        assert_eq!(
            read_sized_range(&backend, &id, 0, length, Some(size)).unwrap(),
            content,
            "{length:?}"
        );
    }
}

/// A server that sends fewer or more bytes than the size is caught, even when
/// the bytes it sends start out right.
#[test]
fn test_a_sized_read_of_another_length_is_an_error() {
    let real = content_of(300 << 10);
    let size = real.len() as u64;
    for served in [
        real[..real.len() - 10].to_vec(),
        [&real[..], b"extra"].concat(),
    ] {
        let served_len = served.len();
        let (backend, id) = wrong_file_server(&real, served);
        let err = read_sized_range(&backend, &id, 0, None, Some(size)).unwrap_err();
        assert!(
            err.to_string()
                .contains(&format!("sent {served_len} bytes")),
            "{err}"
        );
    }
}

/// A read from 0 shorter than the size is partial, so it can't be checked.
#[test]
fn test_a_sized_read_shorter_than_the_file_is_not_checked() {
    let (backend, id) = wrong_file_server(b"the real content", b"other content!!!".to_vec());
    assert_eq!(
        read_sized_range(&backend, &id, 0, Some(5), Some(16)).unwrap(),
        b"other"
    );
    // Nor is one that doesn't start at 0.
    assert_eq!(
        read_sized_range(&backend, &id, 6, None, Some(16)).unwrap(),
        b"content!!!"
    );
}

/// The same file named twice in a tree has one size: a server that sends two
/// different ones is refused, rather than one of them being kept.
#[test]
fn test_two_sizes_for_one_file_are_refused() {
    let entries = vec![
        file_entry("a", b"same", Some(4)),
        file_entry("b", b"same", Some(5)),
    ];
    let tree_id = tree_id_of(&entries);
    let (backend, _fake) = backend_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), vec![entries])]),
        ..FakeServer::default()
    });
    let err = block_on(backend.read_tree_file_sizes(RepoPath::root(), &TreeId::new(tree_id)))
        .unwrap_err();
    assert!(err.to_string().contains("two sizes"), "{err}");
}

/// The same file named twice with the same size is fine.
#[test]
fn test_one_file_named_twice_has_its_size() {
    let entries = vec![
        file_entry("a", b"same", Some(4)),
        file_entry("b", b"same", Some(4)),
    ];
    let tree_id = tree_id_of(&entries);
    let (backend, _fake) = backend_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), vec![entries])]),
        ..FakeServer::default()
    });
    let sizes =
        block_on(backend.read_tree_file_sizes(RepoPath::root(), &TreeId::new(tree_id))).unwrap();
    assert_eq!(
        sizes,
        HashMap::from([(FileId::new(git_blob_id(b"same")), 4)])
    );
}

/// A server tree of `n` sized files, in pages of `page` entries.
fn paged_tree(n: usize, page: usize) -> (Vec<u8>, Vec<Vec<TreeEntry>>) {
    let entries: Vec<TreeEntry> = (0..n)
        .map(|i| file_entry(&format!("f{i:04}"), &content_of(i), Some(i as u64)))
        .collect();
    let tree_id = tree_id_of(&entries);
    (
        tree_id,
        entries.chunks(page).map(<[TreeEntry]>::to_vec).collect(),
    )
}

/// Asks `backend` for the sizes of the empty tree, which needs no call: from
/// then on, `read_tree` keeps the sizes it was sent.
fn ask_for_sizes(backend: &JjServerBackend) {
    let empty_tree_id = backend.empty_tree_id().clone();
    block_on(backend.read_tree_file_sizes(RepoPath::root(), &empty_tree_id)).unwrap();
}

/// A backend that was never asked for sizes (the jj CLI) keeps nothing from
/// `read_tree`.
#[test]
fn test_read_tree_keeps_no_sizes_before_sizes_are_asked_for() {
    let (tree_id, tree_pages) = paged_tree(10, 400);
    let (backend, fake) = backend_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), tree_pages)]),
        ..FakeServer::default()
    });
    let tree_id = TreeId::new(tree_id);

    block_on(backend.read_tree(RepoPath::root(), &tree_id)).unwrap();

    assert!(!backend.tree_sizes.is_on());
    backend.tree_sizes.turn_on();
    assert_eq!(backend.tree_sizes.take(RepoPath::root(), &tree_id), None);
    assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), 1);
}

/// The sizes asked for after `read_tree` come from its answer, for a tree of
/// one page and of three: one `ReadTree` per page, not two.
#[test]
fn test_sizes_after_read_tree_need_no_call() {
    for (pages, n) in [(1, 10), (3, 1000)] {
        let (tree_id, tree_pages) = paged_tree(n, 400);
        assert_eq!(tree_pages.len(), pages);
        let (backend, fake) = backend_on(FakeServer {
            trees: HashMap::from([(tree_id.clone(), tree_pages)]),
            ..FakeServer::default()
        });
        let tree_id = TreeId::new(tree_id);
        ask_for_sizes(&backend);

        block_on(backend.read_tree(RepoPath::root(), &tree_id)).unwrap();
        let sizes = block_on(backend.read_tree_file_sizes(RepoPath::root(), &tree_id)).unwrap();

        assert_eq!(sizes.len(), n);
        for i in 0..n {
            assert_eq!(sizes[&FileId::new(git_blob_id(&content_of(i)))], i as u64);
        }
        assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), pages);
    }
}

/// The sizes of a `read_tree` answer are used once: asked for again, they
/// come from the server.
#[test]
fn test_sizes_after_read_tree_are_used_once() {
    let (tree_id, tree_pages) = paged_tree(10, 400);
    let (backend, fake) = backend_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), tree_pages)]),
        ..FakeServer::default()
    });
    let tree_id = TreeId::new(tree_id);
    ask_for_sizes(&backend);

    block_on(backend.read_tree(RepoPath::root(), &tree_id)).unwrap();
    let first = block_on(backend.read_tree_file_sizes(RepoPath::root(), &tree_id)).unwrap();
    let second = block_on(backend.read_tree_file_sizes(RepoPath::root(), &tree_id)).unwrap();

    assert_eq!(first, second);
    assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), 2);
}

/// A `read_tree` that fails keeps nothing for the sizes: they are asked for
/// and refused again.
#[test]
fn test_sizes_after_a_failed_read_tree_are_asked_for() {
    let requested = vec![0x42; jj_server_common::TREE_ID_LENGTH];
    let (backend, fake) = backend_on(FakeServer {
        trees: HashMap::from([(
            requested.clone(),
            vec![vec![file_entry("a", b"a", Some(1))]],
        )]),
        ..FakeServer::default()
    });
    let tree_id = TreeId::new(requested);
    ask_for_sizes(&backend);

    let err = block_on(backend.read_tree(RepoPath::root(), &tree_id)).unwrap_err();
    assert!(err.to_string().contains("digest mismatch"), "{err}");
    let err = block_on(backend.read_tree_file_sizes(RepoPath::root(), &tree_id)).unwrap_err();
    assert!(err.to_string().contains("digest mismatch"), "{err}");
    assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), 2);
}

/// A staged tree is read from the write batcher, and nothing is kept for its
/// sizes.
#[test]
fn test_read_tree_of_a_staged_tree_keeps_no_sizes() {
    let (backend, fake) = backend_on(FakeServer::default());
    let batcher = Arc::new(WriteBatcher::new(
        backend.server_url.clone(),
        "proj-1",
        "repo-1",
    ));
    let backend = backend.with_write_batcher(batcher);
    ask_for_sizes(&backend);
    let path = RepoPath::from_internal_string("a").unwrap();
    let file_id =
        block_on(backend.write_file(path, &mut futures::io::Cursor::new(b"staged".to_vec())))
            .unwrap();
    let tree = jj_lib::backend::Tree::from_sorted_entries(vec![(
        path.components().next().unwrap().to_owned(),
        jj_lib::backend::TreeValue::File {
            id: file_id,
            executable: false,
            copy_id: jj_lib::backend::CopyId::placeholder(),
        },
    )]);
    let tree_id = block_on(backend.write_tree(RepoPath::root(), &tree)).unwrap();

    block_on(backend.read_tree(RepoPath::root(), &tree_id)).unwrap();

    assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), 0);
    assert_eq!(backend.tree_sizes.take(RepoPath::root(), &tree_id), None);
}

/// A staged file's length still wins over the size `read_tree` was sent.
#[test]
fn test_the_length_of_a_staged_file_wins_after_read_tree() {
    let entries = vec![file_entry("a", b"staged", Some(999))];
    let tree_id = TreeId::new(tree_id_of(&entries));
    let (backend, fake) = backend_on(FakeServer {
        trees: HashMap::from([(tree_id.to_bytes(), vec![entries])]),
        ..FakeServer::default()
    });
    let batcher = Arc::new(WriteBatcher::new(
        backend.server_url.clone(),
        "proj-1",
        "repo-1",
    ));
    let backend = backend.with_write_batcher(batcher);
    let id = block_on(backend.write_file(
        RepoPath::from_internal_string("a").unwrap(),
        &mut futures::io::Cursor::new(b"staged".to_vec()),
    ))
    .unwrap();
    ask_for_sizes(&backend);

    block_on(backend.read_tree(RepoPath::root(), &tree_id)).unwrap();
    let sizes = block_on(backend.read_tree_file_sizes(RepoPath::root(), &tree_id)).unwrap();

    assert_eq!(sizes, HashMap::from([(id, 6)]));
    assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), 1);
}

/// Two sizes for one file are refused after `read_tree` too.
#[test]
fn test_two_sizes_for_one_file_are_refused_after_read_tree() {
    let entries = vec![
        file_entry("a", b"same", Some(4)),
        file_entry("b", b"same", Some(5)),
    ];
    let tree_id = TreeId::new(tree_id_of(&entries));
    let (backend, fake) = backend_on(FakeServer {
        trees: HashMap::from([(tree_id.to_bytes(), vec![entries])]),
        ..FakeServer::default()
    });
    ask_for_sizes(&backend);

    block_on(backend.read_tree(RepoPath::root(), &tree_id)).unwrap();
    let err = block_on(backend.read_tree_file_sizes(RepoPath::root(), &tree_id)).unwrap_err();

    assert!(err.to_string().contains("two sizes"), "{err}");
    assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), 1);
}

/// A `read_tree` that fails on its second page keeps nothing: the sizes then
/// come from the server, and the next successful `read_tree` hands its sizes
/// over again.
#[test]
fn test_a_read_tree_failing_mid_pages_keeps_nothing() {
    let (tree_id, tree_pages) = paged_tree(1000, 400);
    let (backend, fake) = backend_on(FakeServer {
        trees: HashMap::from([(tree_id.clone(), tree_pages)]),
        fail_second_page_once: true.into(),
        ..FakeServer::default()
    });
    let tree_id = TreeId::new(tree_id);
    ask_for_sizes(&backend);

    block_on(backend.read_tree(RepoPath::root(), &tree_id)).unwrap_err();
    assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), 2);
    let sizes = block_on(backend.read_tree_file_sizes(RepoPath::root(), &tree_id)).unwrap();
    assert_eq!(sizes.len(), 1000);
    assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), 5);

    block_on(backend.read_tree(RepoPath::root(), &tree_id)).unwrap();
    let sizes = block_on(backend.read_tree_file_sizes(RepoPath::root(), &tree_id)).unwrap();
    assert_eq!(sizes.len(), 1000);
    assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), 8);
}

/// Sizes kept for one tree are not used for another: each tree gets its own
/// sizes, the other tree's from the server.
#[test]
fn test_sizes_kept_for_one_tree_are_not_used_for_another() {
    let entries_a = vec![file_entry("f", b"aaaa", Some(4))];
    let entries_b = vec![file_entry("f", b"bbbbbbb", Some(7))];
    let tree_a = tree_id_of(&entries_a);
    let tree_b = tree_id_of(&entries_b);
    let (backend, fake) = backend_on(FakeServer {
        trees: HashMap::from([
            (tree_a.clone(), vec![entries_a]),
            (tree_b.clone(), vec![entries_b]),
        ]),
        ..FakeServer::default()
    });
    let (tree_a, tree_b) = (TreeId::new(tree_a), TreeId::new(tree_b));
    ask_for_sizes(&backend);

    block_on(backend.read_tree(RepoPath::root(), &tree_a)).unwrap();
    let sizes_b = block_on(backend.read_tree_file_sizes(RepoPath::root(), &tree_b)).unwrap();
    assert_eq!(
        sizes_b,
        HashMap::from([(FileId::new(git_blob_id(b"bbbbbbb")), 7)])
    );
    assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), 2);
    let sizes_a = block_on(backend.read_tree_file_sizes(RepoPath::root(), &tree_a)).unwrap();
    assert_eq!(
        sizes_a,
        HashMap::from([(FileId::new(git_blob_id(b"aaaa")), 4)])
    );
    assert_eq!(fake.read_tree_calls.load(Ordering::SeqCst), 2);
}
