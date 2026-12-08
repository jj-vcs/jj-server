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

//! `JjServerBackend::read_tree_file_sizes` and `read_file_range` against a
//! real jj-server: the sizes `WriteTree` stores, and the server's range
//! semantics (a range at or past the end of a file is empty).

use std::collections::HashMap;

use futures::StreamExt as _;
use jj_lib::backend::Backend as _;
use jj_lib::backend::CopyId;
use jj_lib::backend::FileId;
use jj_lib::backend::Tree;
use jj_lib::backend::TreeValue;
use jj_lib::repo_path::RepoPath;
use jj_lib::repo_path::RepoPathComponentBuf;
use jj_server_lib::backend::JjServerBackend;

async fn read_range(
    backend: &JjServerBackend,
    id: &FileId,
    offset: u64,
    length: Option<u64>,
) -> Vec<u8> {
    let mut chunks = backend
        .read_file_range(RepoPath::root(), id, offset, length, None)
        .await
        .unwrap();
    let mut content = vec![];
    while let Some(chunk) = chunks.next().await {
        content.extend_from_slice(&chunk.unwrap());
    }
    content
}

#[tokio::test]
async fn test_tree_file_sizes_and_file_ranges_from_a_server() {
    let workspace = testutils::TestWorkspace::init().await;
    let backend = JjServerBackend::load(&workspace.repo_path().join(".jj/repo/store")).unwrap();
    // Larger than the server's 64 KiB chunks.
    let big: Vec<u8> = (0..300 * 1024)
        .map(|i| ((i * 31 + 7) & 0xff) as u8)
        .collect();
    let small = b"small\n".to_vec();
    let mut ids = vec![];
    for (name, content) in [("big", &big), ("small", &small)] {
        let id = backend
            .write_file(
                RepoPath::from_internal_string(name).unwrap(),
                &mut futures::io::Cursor::new(content.clone()),
            )
            .await
            .unwrap();
        ids.push(id);
    }
    let file = |id: &FileId| TreeValue::File {
        id: id.clone(),
        executable: false,
        copy_id: CopyId::placeholder(),
    };
    let tree = Tree::from_sorted_entries(vec![
        (RepoPathComponentBuf::new("big").unwrap(), file(&ids[0])),
        (RepoPathComponentBuf::new("small").unwrap(), file(&ids[1])),
    ]);
    let tree_id = backend.write_tree(RepoPath::root(), &tree).await.unwrap();

    let sizes = backend
        .read_tree_file_sizes(RepoPath::root(), &tree_id)
        .await
        .unwrap();
    assert_eq!(
        sizes,
        HashMap::from([
            (ids[0].clone(), big.len() as u64),
            (ids[1].clone(), small.len() as u64),
        ])
    );

    let len = big.len() as u64;
    assert_eq!(
        read_range(&backend, &ids[0], 100_000, Some(70_000)).await,
        &big[100_000..170_000]
    );
    assert_eq!(read_range(&backend, &ids[0], 0, None).await, big);
    assert_eq!(read_range(&backend, &ids[0], 0, Some(len + 1)).await, big);
    assert_eq!(
        read_range(&backend, &ids[0], len - 3, None).await,
        &big[big.len() - 3..]
    );
    assert_eq!(read_range(&backend, &ids[0], len, None).await, b"");
    assert_eq!(read_range(&backend, &ids[0], len + 10, Some(5)).await, b"");
}
