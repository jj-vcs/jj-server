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

#[test]
fn test_hex_prefix_byte_bounds_even_and_odd_nibbles() {
    let (min_even, max_even) = hex_prefix_byte_bounds("4b82", 4).unwrap().unwrap();
    assert_eq!(min_even, vec![0x4b, 0x82, 0x00, 0x00]);
    assert_eq!(max_even, vec![0x4b, 0x82, 0xff, 0xff]);

    let (min_odd, max_odd) = hex_prefix_byte_bounds("4b8", 4).unwrap().unwrap();
    assert_eq!(min_odd, vec![0x4b, 0x80, 0x00, 0x00]);
    assert_eq!(max_odd, vec![0x4b, 0x8f, 0xff, 0xff]);
}

#[test]
fn test_hex_prefix_byte_bounds_rejects_invalid_input() {
    assert!(hex_prefix_byte_bounds("zz", 4).is_err());
    assert!(hex_prefix_byte_bounds("01020304zz", 4).is_err());
    assert_eq!(hex_prefix_byte_bounds("0102030405", 4).unwrap(), None);
}

#[test]
fn test_normalize_change_id_prefix_to_hex() {
    assert_eq!(normalize_change_id_prefix_to_hex("zyxk").unwrap(), "012f");
    assert_eq!(normalize_change_id_prefix_to_hex("01ab").unwrap(), "01ab");
    assert!(normalize_change_id_prefix_to_hex("01zk").is_err());
}

#[tokio::test]
async fn test_composite_store_enforces_dependency_validation_size_enrichment_and_sort_order() {
    let store = CompositeStore::in_memory();
    store.register_repo("repo-a", Some("alpha")).await.unwrap();
    store.register_repo("repo-b", Some("beta")).await.unwrap();

    let blob_id = vec![0x11; 20];
    let sub_tree_id = vec![0x33; 20];
    // Writing a tree referencing an unuploaded file fails with MissingDependency.
    let tree_entries = vec![TreeEntry {
        name: "readme.md".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: blob_id.clone(),
                executable: false,
                copy_id: vec![],
                size_bytes: None,
            })),
        }),
        ..Default::default()
    }];
    let err = store
        .put_tree("repo-a", &[0x22; 20], &tree_entries)
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::MissingDependency { .. }));

    // Upload the blob and a subtree into repo-a; write entries in Git trailing-slash order
    // (`"foo.rs"` before directory `"foo"`) and verify ReadTree returns UTF-8 byte order
    // (`"foo"` before `"foo.rs"`) with `size_bytes = Some(11)` populated.
    store
        .put_file("repo-a", &blob_id, Bytes::from_static(b"hello world"))
        .await
        .unwrap();
    store.put_tree("repo-a", &sub_tree_id, &[]).await.unwrap();

    let git_ordered = vec![
        TreeEntry {
            name: "foo.rs".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: blob_id.clone(),
                    executable: false,
                    copy_id: vec![],
                    size_bytes: None,
                })),
            }),
            ..Default::default()
        },
        TreeEntry {
            name: "foo".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::TreeId(sub_tree_id.clone())),
            }),
            ..Default::default()
        },
    ];
    store
        .put_tree("repo-a", &[0x22; 20], &git_ordered)
        .await
        .unwrap();

    let fetched = store.get_tree("repo-a", &[0x22; 20]).await.unwrap();
    assert_eq!(fetched.len(), 2);
    assert_eq!(fetched[0].name, "foo");
    assert_eq!(fetched[1].name, "foo.rs");
    match fetched[1].value.as_ref().unwrap().value.as_ref().unwrap() {
        tree_value::Value::File(f) => assert_eq!(f.size_bytes, Some(11)),
        other => panic!("expected File, got {other:?}"),
    }

    let (page1, tok1) = store
        .get_tree_page("repo-a", &[0x22; 20], "", 1)
        .await
        .unwrap();
    assert_eq!(page1.len(), 1);
    assert_eq!(page1[0].name, "foo");
    assert_eq!(tok1, "foo");
    let (page2, tok2) = store
        .get_tree_page("repo-a", &[0x22; 20], &tok1, 1)
        .await
        .unwrap();
    assert_eq!(page2.len(), 1);
    assert_eq!(page2[0].name, "foo.rs");
    assert!(tok2.is_empty());

    // repo-b cannot probe repo-a's blob until repo-b links it.
    assert!(matches!(
        store.get_file_range("repo-b", &blob_id, 0, None).await,
        Err(StoreError::ObjectNotFound { .. })
    ));
}

#[tokio::test]
async fn test_sqlite_and_local_fs_blob_store_range_reads_and_durability() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("meta.db");
    let blob_dir = dir.path().join("blobs_dir");

    let meta = Arc::new(SqliteMetadataStore::open(&db_path).unwrap());
    let blobs = Arc::new(LocalFsBlobStore::open(&blob_dir).unwrap());
    let store = CompositeStore::new(meta, blobs);

    store
        .register_repo("repo-sql", Some("sql-alias"))
        .await
        .unwrap();
    let blob_id = vec![0x42; 20];
    let payload = Bytes::from_static(b"0123456789abcdef");
    store.put_file("repo-sql", &blob_id, payload).await.unwrap();

    let slice = store
        .get_file_range("repo-sql", &blob_id, 4, Some(6))
        .await
        .unwrap();
    assert_eq!(slice.as_ref(), b"456789");

    let eof_slice = store
        .get_file_range("repo-sql", &blob_id, 16, Some(1))
        .await
        .unwrap();
    assert!(eof_slice.is_empty());

    assert!(matches!(
        store
            .get_file_range("repo-sql", &blob_id, 17, Some(1))
            .await,
        Err(StoreError::OutOfRange(_))
    ));
}

#[tokio::test]
async fn test_put_tree_is_insert_only_per_project() {
    let store = CompositeStore::in_memory();
    store.register_repo("repo-p1", None).await.unwrap();
    store.register_repo("repo-p2", None).await.unwrap();

    let blob_id = vec![0x11; 20];
    let tree_id = vec![0x22; 20];
    store
        .put_file("repo-p1", &blob_id, Bytes::from_static(b"immutable"))
        .await
        .unwrap();

    let original_entry = TreeEntry {
        name: "a.txt".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: blob_id.clone(),
                executable: false,
                copy_id: vec![],
                size_bytes: None,
            })),
        }),
        ..Default::default()
    };
    store
        .put_tree("repo-p1", &tree_id, std::slice::from_ref(&original_entry))
        .await
        .unwrap();

    // Attempting to rewrite the same `tree_id` in the same project leaves the stored
    // entries unchanged.
    let injected_entry = TreeEntry {
        name: "injected_submodule".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::GitSubmoduleId(vec![0x99; 20])),
        }),
        ..Default::default()
    };
    store
        .put_tree(
            "repo-p1",
            &tree_id,
            &[original_entry.clone(), injected_entry],
        )
        .await
        .unwrap();

    let stored = store.get_tree("repo-p1", &tree_id).await.unwrap();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].name, "a.txt");

    // A separate project does not inherit `tree_id` and still enforces dependency checks.
    let err = store
        .put_tree("repo-p2", &tree_id, std::slice::from_ref(&original_entry))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MissingDependency {
            missing_kind: "file",
            ..
        }
    ));
}

#[tokio::test]
async fn test_put_commit_batches_parent_generations_and_overlong_prefixes_return_no_match() {
    let store = CompositeStore::in_memory();
    store.register_repo("repo-gen", None).await.unwrap();

    let make_commit = |commit_id: Vec<u8>, change_id: Vec<u8>, parents: Vec<Vec<u8>>| Commit {
        commit_id,
        change_id,
        parent_commit_ids: parents,
        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        description: "commit\n".to_string(),
        author: None,
        committer: None,
        predecessors: vec![],
        conflict_labels: vec![],
        secure_sig: None,
        raw_git_commit: vec![],
        external_ids: Default::default(),
    };

    // Build a chain of depth 4 (generations 1..=4) plus 18 sibling root-parented commits.
    let mut chain_prev = jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec();
    for depth in 1..=4u8 {
        let cid = vec![depth; 20];
        let commit = make_commit(cid.clone(), vec![depth; 16], vec![chain_prev]);
        store.put_commit("repo-gen", &cid, &commit).await.unwrap();
        chain_prev = cid;
    }
    let mut merge_parents = vec![chain_prev];
    for idx in 10..28u8 {
        let cid = vec![idx; 20];
        let commit = make_commit(
            cid.clone(),
            vec![idx; 16],
            vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        );
        store.put_commit("repo-gen", &cid, &commit).await.unwrap();
        merge_parents.push(cid);
    }

    let merge_id = vec![0xfe; 20];
    let merge_commit = make_commit(merge_id.clone(), vec![0xfe; 16], merge_parents.clone());
    store
        .put_commit("repo-gen", &merge_id, &merge_commit)
        .await
        .unwrap();
    assert_eq!(
        store
            .metadata
            .get_commit_generation("repo-gen", &merge_id)
            .await
            .unwrap(),
        Some(5)
    );

    let mut missing_parents = merge_parents;
    missing_parents.push(vec![0xee; 20]);
    let bad_commit = make_commit(vec![0xfd; 20], vec![0xfd; 16], missing_parents);
    let err = store
        .put_commit("repo-gen", &[0xfd; 20], &bad_commit)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::MissingDependency {
            missing_kind: "parent commit",
            ..
        }
    ));

    // Over-long valid prefixes resolve to NoMatch rather than InvalidArgument.
    assert_eq!(
        store
            .resolve_commit_prefix("repo-gen", &"fe".repeat(32))
            .await
            .unwrap(),
        IdPrefixResolution::NoMatch
    );
    assert_eq!(
        store
            .resolve_operation_prefix("repo-gen", &"00".repeat(64))
            .await
            .unwrap(),
        IdPrefixResolution::NoMatch
    );
}

#[tokio::test]
async fn test_list_commits_full_scan_carries_page1_watermark_across_pages() {
    let dir = tempfile::tempdir().unwrap();
    let sql_meta = Arc::new(SqliteMetadataStore::open(&dir.path().join("scan.db")).unwrap());
    let sql_blobs = Arc::new(LocalFsBlobStore::open(dir.path().join("blobs")).unwrap());
    let stores = [
        CompositeStore::in_memory(),
        CompositeStore::new(sql_meta, sql_blobs),
    ];

    for store in stores {
        store.register_repo("scan-repo", None).await.unwrap();

        let make_commit = |byte: u8| Commit {
            commit_id: vec![byte; 20],
            change_id: vec![byte; 16],
            parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            description: format!("commit {byte:#04x}\n"),
            author: None,
            committer: None,
            predecessors: vec![],
            conflict_labels: vec![],
            secure_sig: None,
            raw_git_commit: vec![],
            external_ids: Default::default(),
        };

        // Seed 3 commits whose IDs sort above 0x05 (`0x10`, `0x20`, `0x30`).
        for b in [0x10u8, 0x20, 0x30] {
            let c = make_commit(b);
            store
                .put_commit("scan-repo", &c.commit_id, &c)
                .await
                .unwrap();
        }

        // Read page 1 of a full scan (`page_size = 2`): returns `[0x10, 0x20]` and W1.
        let (p1, tok1, sync1) = store
            .list_commits_with_sync("scan-repo", &[], 2, &[])
            .await
            .unwrap();
        assert_eq!(p1, vec![vec![0x10; 20], vec![0x20; 20]]);
        assert!(!tok1.is_empty());
        assert!(!sync1.is_empty());

        // Mid-scan concurrent writer inserts commit `0x05`, which sorts BEFORE page 1's
        // cursor (`0x20`) and therefore will not appear in page 2 of the key-ordered scan.
        let low_commit = make_commit(0x05);
        store
            .put_commit("scan-repo", &low_commit.commit_id, &low_commit)
            .await
            .unwrap();

        // Final page returns `[0x30]` and MUST preserve `sync1` rather than recomputing an
        // end-of-scan watermark past `0x05`.
        let (p2, tok2, sync2) = store
            .list_commits_with_sync("scan-repo", &tok1, 2, &[])
            .await
            .unwrap();
        assert_eq!(p2, vec![vec![0x30; 20]]);
        assert!(tok2.is_empty());
        assert_eq!(sync2, sync1);

        // Subsequent incremental sync from `sync2` discovers `0x05` instead of losing it.
        let (delta, delta_next, _) = store
            .list_commits_with_sync("scan-repo", &[], 10, &sync2)
            .await
            .unwrap();
        assert_eq!(delta, vec![vec![0x05; 20]]);
        assert!(delta_next.is_empty());
    }
}

#[tokio::test]
async fn test_get_tree_page_enforces_ceiling_when_page_size_is_zero() {
    let dir = tempfile::tempdir().unwrap();
    let sql_meta = Arc::new(SqliteMetadataStore::open(&dir.path().join("tree_cap.db")).unwrap());
    let sql_blobs = Arc::new(LocalFsBlobStore::open(dir.path().join("blobs")).unwrap());
    let stores = [
        CompositeStore::in_memory(),
        CompositeStore::new(sql_meta, sql_blobs),
    ];

    for store in stores {
        store.register_repo("tree-cap-repo", None).await.unwrap();
        let blob_id = vec![0x44; 20];
        store
            .put_file("tree-cap-repo", &blob_id, Bytes::from_static(b"data"))
            .await
            .unwrap();

        let entries: Vec<TreeEntry> = ["a", "b", "c", "d", "e"]
            .into_iter()
            .map(|name| TreeEntry {
                name: name.to_string(),
                value: Some(TreeValue {
                    value: Some(tree_value::Value::File(File {
                        id: blob_id.clone(),
                        executable: false,
                        copy_id: Vec::new(),
                        size_bytes: None,
                    })),
                }),
                ..Default::default()
            })
            .collect();
        let tree_id = vec![0x55; 20];
        store
            .put_tree("tree-cap-repo", &tree_id, &entries)
            .await
            .unwrap();

        // `page_size = 0` must still honor the ceiling and return `next_page_token`.
        let (p1, tok1) = store
            .get_tree_page_with_cap("tree-cap-repo", &tree_id, "", 0, 2)
            .await
            .unwrap();
        assert_eq!(
            p1.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(),
            vec!["a", "b"]
        );
        assert_eq!(tok1, "b");

        // Requesting `page_size > cap` is also clamped to `cap`.
        let (p2, tok2) = store
            .get_tree_page_with_cap("tree-cap-repo", &tree_id, &tok1, 100, 2)
            .await
            .unwrap();
        assert_eq!(
            p2.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(),
            vec!["c", "d"]
        );
        assert_eq!(tok2, "d");

        let (p3, tok3) = store
            .get_tree_page_with_cap("tree-cap-repo", &tree_id, &tok2, 0, 2)
            .await
            .unwrap();
        assert_eq!(
            p3.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(),
            vec!["e"]
        );
        assert!(tok3.is_empty());

        // In-process `get_tree` still returns the complete tree.
        let full = store.get_tree("tree-cap-repo", &tree_id).await.unwrap();
        assert_eq!(full.len(), 5);

        // Batched `find_existing_trees` handles present, missing, and virtual empty trees.
        let missing_tree = vec![0x99; 20];
        let existing = store
            .find_existing_trees(
                "tree-cap-repo",
                &[
                    tree_id.clone(),
                    missing_tree.clone(),
                    jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
                ],
            )
            .await
            .unwrap();
        assert!(existing.contains(&tree_id));
        assert!(existing.contains(jj_server_common::EMPTY_TREE_ID_BYTES.as_slice()));
        assert!(!existing.contains(&missing_tree));
    }
}

#[tokio::test]
async fn test_get_file_range_returns_corruption_when_blob_payload_missing_from_blob_store() {
    let meta = Arc::new(MemoryMetadataStore::new());
    let blobs = Arc::new(MemoryBlobStore::new());
    let store = CompositeStore::new(meta.clone(), blobs);
    store
        .register_repo("corrupt-blob-repo", None)
        .await
        .unwrap();

    let file_id = vec![0x77; 20];
    meta.put_blob_record(
        "corrupt-blob-repo",
        &BlobRecord {
            blob_id: file_id.clone(),
            content_size: 42,
            inline_content: None,
            primary_location: Some("memory://default".to_string()),
            replicated_locations: vec!["memory://default".to_string()],
        },
    )
    .await
    .unwrap();

    let err = store
        .get_file_range("corrupt-blob-repo", &file_id, 0, None)
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::Corruption(_)), "{err:?}");
    assert_eq!(tonic::Status::from(err).code(), tonic::Code::DataLoss);
}

#[tokio::test]
async fn test_get_file_range_and_stream_detect_truncated_disk_blobs_and_inline_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    let meta = Arc::new(SqliteMetadataStore::open(&dir.path().join("trunc.db")).unwrap());
    let blobs = Arc::new(LocalFsBlobStore::open(dir.path().join("blobs")).unwrap());
    let store = CompositeStore::new(meta.clone(), blobs);
    store.register_repo("trunc-repo", None).await.unwrap();

    // Store a 100-byte blob on LocalFsBlobStore, then truncate it on disk to 40 bytes.
    let file_id = vec![0x88; 20];
    let payload = Bytes::from(vec![0xab; 100]);
    store
        .put_file("trunc-repo", &file_id, payload)
        .await
        .unwrap();
    let hex_id = hex::encode(&file_id);
    let disk_path = dir
        .path()
        .join("blobs")
        .join("blobs")
        .join(&hex_id[0..2])
        .join(&hex_id[2..4])
        .join(&hex_id);
    std::fs::write(&disk_path, vec![0xab; 40]).unwrap();

    // Both offset=0 and offset between truncated disk size (40) and content_size (100)
    // must surface StoreError::Corruption (DATA_LOSS), never silent OK or OutOfRange.
    for (offset, max_bytes) in [(0, None), (0, Some(10)), (60, None), (100, None)] {
        let err = store
            .get_file_range("trunc-repo", &file_id, offset, max_bytes)
            .await
            .unwrap_err();
        assert!(
            matches!(err, StoreError::Corruption(_)),
            "get_file_range(offset={offset}, max_bytes={max_bytes:?}) expected Corruption, got {err:?}"
        );
        assert_eq!(tonic::Status::from(err).code(), tonic::Code::DataLoss);

        let stream_err = store
            .get_file_range_stream("trunc-repo", &file_id, offset, max_bytes)
            .await
            .unwrap_err();
        assert!(
            matches!(stream_err, StoreError::Corruption(_)),
            "get_file_range_stream(offset={offset}, max_bytes={max_bytes:?}) expected Corruption, got {stream_err:?}"
        );
        assert_eq!(
            tonic::Status::from(stream_err).code(),
            tonic::Code::DataLoss
        );
    }

    // Offset strictly past metadata content_size still returns OutOfRange.
    let oor = store
        .get_file_range("trunc-repo", &file_id, 101, None)
        .await
        .unwrap_err();
    assert!(matches!(oor, StoreError::OutOfRange(_)), "{oor:?}");

    // Oversized on-disk blob also surfaces Corruption.
    std::fs::write(&disk_path, vec![0xab; 120]).unwrap();
    let over_err = store
        .get_file_range("trunc-repo", &file_id, 0, None)
        .await
        .unwrap_err();
    assert!(
        matches!(over_err, StoreError::Corruption(_)),
        "{over_err:?}"
    );

    // Mismatched inline_content length vs content_size returns Corruption (DATA_LOSS).
    let inline_id = vec![0x89; 20];
    meta.put_blob_record(
        "trunc-repo",
        &BlobRecord {
            blob_id: inline_id.clone(),
            content_size: 50,
            inline_content: Some(Bytes::from_static(b"short")),
            primary_location: None,
            replicated_locations: Vec::new(),
        },
    )
    .await
    .unwrap();
    let inline_err = store
        .get_file_range("trunc-repo", &inline_id, 0, None)
        .await
        .unwrap_err();
    assert!(
        matches!(inline_err, StoreError::Corruption(_)),
        "{inline_err:?}"
    );
    assert_eq!(
        tonic::Status::from(inline_err).code(),
        tonic::Code::DataLoss
    );
    let inline_stream_err = store
        .get_file_range_stream("trunc-repo", &inline_id, 0, None)
        .await
        .unwrap_err();
    assert!(
        matches!(inline_stream_err, StoreError::Corruption(_)),
        "{inline_stream_err:?}"
    );
    assert_eq!(
        tonic::Status::from(inline_stream_err).code(),
        tonic::Code::DataLoss
    );

    // Default BlobStore::get_blob_range_stream also detects truncated backing blobs
    // (via MemoryBlobStore) for both offset=0 and offset between backing len and content_size.
    let mem_meta = Arc::new(MemoryMetadataStore::new());
    let mem_blobs = Arc::new(MemoryBlobStore::new());
    let mem_store = CompositeStore::new(mem_meta.clone(), mem_blobs.clone());
    mem_store
        .register_repo("mem-trunc-repo", None)
        .await
        .unwrap();
    let mem_file = vec![0x90; 20];
    mem_blobs
        .put_blob(&mem_file, Bytes::from(vec![0x11; 10]))
        .await
        .unwrap();
    mem_meta
        .put_blob_record(
            "mem-trunc-repo",
            &BlobRecord {
                blob_id: mem_file.clone(),
                content_size: 50,
                inline_content: None,
                primary_location: Some("memory://default".to_string()),
                replicated_locations: vec!["memory://default".to_string()],
            },
        )
        .await
        .unwrap();
    for offset in [0u64, 25, 50] {
        assert!(matches!(
            mem_store
                .get_file_range("mem-trunc-repo", &mem_file, offset, None)
                .await,
            Err(StoreError::Corruption(_))
        ));
        assert!(matches!(
            mem_store
                .get_file_range_stream("mem-trunc-repo", &mem_file, offset, None)
                .await,
            Err(StoreError::Corruption(_))
        ));
    }
}

#[tokio::test]
async fn test_list_commits_page_token_rejects_zero_oversized_and_bad_commit_id_len() {
    let store = CompositeStore::in_memory();
    store.register_repo("tok-repo", None).await.unwrap();

    let make_token = |watermark_len: u32, watermark_bytes: usize, after_len: usize| {
        let mut tok = Vec::new();
        tok.extend_from_slice(&watermark_len.to_be_bytes());
        tok.extend(std::iter::repeat_n(0x01u8, watermark_bytes));
        tok.extend(std::iter::repeat_n(0xaa, after_len));
        tok
    };

    let bad_tokens = [
        // Truncated length header
        vec![0, 1],
        // Zero-length watermark
        make_token(0, 0, jj_server_common::COMMIT_ID_LENGTH),
        // Oversized watermark (> 256 bytes)
        make_token(
            (MAX_WATERMARK_BYTES + 1) as u32,
            MAX_WATERMARK_BYTES + 1,
            jj_server_common::COMMIT_ID_LENGTH,
        ),
        // Bad after commit_id length (0, 19, 21)
        make_token(8, 8, 0),
        make_token(8, 8, jj_server_common::COMMIT_ID_LENGTH - 1),
        make_token(8, 8, jj_server_common::COMMIT_ID_LENGTH + 1),
    ];
    for (idx, tok) in bad_tokens.iter().enumerate() {
        let err = store
            .list_commits_with_sync("tok-repo", tok, 10, &[])
            .await
            .unwrap_err();
        assert!(
            matches!(err, StoreError::InvalidArgument(_)),
            "case {idx} expected InvalidArgument, got {err:?}"
        );
    }
}

#[tokio::test]
async fn test_composite_store_symlink_nul_validation() {
    let dir = tempfile::tempdir().unwrap();
    let stores = [
        CompositeStore::in_memory(),
        CompositeStore::new(
            Arc::new(SqliteMetadataStore::open(&dir.path().join("sym_nul.db")).unwrap()),
            Arc::new(MemoryBlobStore::new()),
        ),
    ];
    for store in stores {
        store.register_repo("sym-repo", None).await.unwrap();
        let sym_id = [0x51u8; jj_server_common::SYMLINK_ID_LENGTH];
        assert!(matches!(
            store.put_symlink("sym-repo", &sym_id, "bad\0target").await,
            Err(StoreError::InvalidArgument(_))
        ));

        // Seed corrupt NUL target directly in MetadataStore; CompositeStore::get_symlink
        // must surface StoreError::Corruption regardless of metadata backend.
        store
            .metadata()
            .put_symlink("sym-repo", &sym_id, "corrupt\0target")
            .await
            .unwrap();
        assert!(matches!(
            store.get_symlink("sym-repo", &sym_id).await,
            Err(StoreError::Corruption(_))
        ));
    }
}

#[tokio::test]
async fn test_get_commit_with_generation_memory_and_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let metas: [Arc<dyn MetadataStore>; 2] = [
        Arc::new(MemoryMetadataStore::new()),
        Arc::new(SqliteMetadataStore::open(&dir.path().join("commit_gen.db")).unwrap()),
    ];
    let cid = vec![0x61; jj_server_common::COMMIT_ID_LENGTH];
    let absent_cid = [0x62u8; jj_server_common::COMMIT_ID_LENGTH];
    let commit = Commit {
        commit_id: cid.clone(),
        change_id: vec![0x71; jj_server_common::CHANGE_ID_LENGTH],
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        description: "with gen\n".to_string(),
        ..Default::default()
    };

    for meta in metas {
        meta.register_project("proj-cg", None).await.unwrap();
        assert!(
            meta.get_commit_with_generation("proj-cg", &absent_cid)
                .await
                .unwrap()
                .is_none()
        );
        meta.put_commit("proj-cg", &cid, &commit, 42).await.unwrap();
        let (loaded, gen_num) = meta
            .get_commit_with_generation("proj-cg", &cid)
            .await
            .unwrap()
            .expect("stored commit must be returned with generation");
        assert_eq!(loaded, commit);
        assert_eq!(gen_num, 42);
    }
}

#[tokio::test]
async fn test_put_file_from_temp_file_bounds_inline_reads_by_stream_memory_budget() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        CompositeStore::with_config(
            Arc::new(MemoryMetadataStore::new()),
            Arc::new(MemoryBlobStore::new()),
            CompositeStoreConfig {
                inline_blob_threshold: 1024,
                validate_dependencies: true,
                ..Default::default()
            },
        )
        .with_stream_memory_budget(256),
    );
    store.register_project("proj-budget", None).await.unwrap();

    // Spilled inline-eligible file <= budget waits for stream_memory_budget permits,
    // then completes inline and releases permits.
    let small_path = dir.path().join("small.bin");
    let small_bytes = [0xabu8; 128];
    std::fs::write(&small_path, small_bytes).unwrap();
    let small_id = [0x11u8; jj_server_common::FILE_ID_LENGTH];

    let held = store
        .try_acquire_stream_memory_permit(200)
        .expect("200 of 256 permits should be available");
    let store_clone = Arc::clone(&store);
    let small_path_clone = small_path.clone();
    let task = tokio::spawn(async move {
        store_clone
            .put_file_from_temp_file(
                "proj-budget",
                &small_id,
                &small_path_clone,
                small_bytes.len() as u64,
            )
            .await
    });
    tokio::task::yield_now().await;
    assert!(
        !task.is_finished(),
        "inline finalize must wait when stream_memory_budget has insufficient permits"
    );
    drop(held);
    task.await.unwrap().unwrap();
    assert_eq!(store.stream_memory_budget().available_permits(), 256);
    let small_rec = store
        .metadata()
        .get_blob_record("proj-budget", &small_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        small_rec.inline_content.is_some(),
        "file within both inline threshold and budget should store inline"
    );

    // Spilled file larger than total stream_memory_budget (even if <= inline_blob_threshold)
    // must not deadlock and instead falls back to external BlobStore.
    let medium_path = dir.path().join("medium.bin");
    let medium_bytes = [0xcdu8; 512];
    std::fs::write(&medium_path, medium_bytes).unwrap();
    let medium_id = [0x22u8; jj_server_common::FILE_ID_LENGTH];
    store
        .put_file_from_temp_file(
            "proj-budget",
            &medium_id,
            &medium_path,
            medium_bytes.len() as u64,
        )
        .await
        .unwrap();
    let medium_rec = store
        .metadata()
        .get_blob_record("proj-budget", &medium_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        medium_rec.inline_content.is_none(),
        "file exceeding stream_memory_budget must fall back to external BlobStore"
    );
    assert_eq!(
        store
            .get_file_range("proj-budget", &medium_id, 0, None)
            .await
            .unwrap()
            .as_ref(),
        medium_bytes.as_slice()
    );
}

/// Parameterized contract suite exercising project-scoped commit, tree, symlink, and blob
/// metadata operations against any [`MetadataStore`] implementation.
pub(crate) async fn run_object_metadata_contract_tests(meta: &dyn MetadataStore) {
    let tag = uuid::Uuid::new_v4().simple().to_string();
    let proj_a = format!("ct-obj-a-{}", &tag[..8]);
    let proj_b = format!("ct-obj-b-{}", &tag[..8]);
    meta.register_project(&proj_a, None).await.unwrap();
    meta.register_project(&proj_b, None).await.unwrap();

    // 1. Commits: put/get/has/generations, keyset listing, incremental watermark sync, prefix.
    let watermark0 = meta.current_commit_watermark(&proj_a).await.unwrap();
    let c1_id = vec![0x10; jj_server_common::COMMIT_ID_LENGTH];
    let c2_id = vec![
        0x10, 0x20, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1,
    ];
    let c3_id = vec![0x30; jj_server_common::COMMIT_ID_LENGTH];
    let make_commit = |cid: &[u8], ch: u8, desc: &str| Commit {
        commit_id: cid.to_vec(),
        change_id: vec![ch; jj_server_common::CHANGE_ID_LENGTH],
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        description: desc.to_string(),
        ..Default::default()
    };
    let c1 = make_commit(&c1_id, 0xa1, "commit 1\n");
    let c2 = make_commit(&c2_id, 0xa2, "commit 2\n");
    let c3 = make_commit(&c3_id, 0xa3, "commit 3\n");

    assert!(!meta.has_commit(&proj_a, &c1_id).await.unwrap());
    assert!(meta.get_commit(&proj_a, &c1_id).await.unwrap().is_none());
    meta.put_commit(&proj_a, &c1_id, &c1, 1).await.unwrap();
    // Insert-only idempotency must preserve the original commit and generation.
    let c1_alt = make_commit(&c1_id, 0xff, "overwritten\n");
    meta.put_commit(&proj_a, &c1_id, &c1_alt, 99).await.unwrap();
    assert!(meta.has_commit(&proj_a, &c1_id).await.unwrap());
    assert_eq!(
        meta.get_commit(&proj_a, &c1_id).await.unwrap(),
        Some(c1.clone())
    );
    assert_eq!(
        meta.get_commit_with_generation(&proj_a, &c1_id)
            .await
            .unwrap(),
        Some((c1.clone(), 1))
    );
    // Project isolation.
    assert!(!meta.has_commit(&proj_b, &c1_id).await.unwrap());

    meta.put_commit(&proj_a, &c2_id, &c2, 2).await.unwrap();
    meta.put_commit(&proj_a, &c3_id, &c3, 3).await.unwrap();

    let gens = meta
        .get_commit_generations(&proj_a, &[c1_id.clone(), c3_id.clone(), vec![0x99; 20]])
        .await
        .unwrap();
    assert_eq!(gens.get(&c1_id), Some(&1));
    assert_eq!(gens.get(&c3_id), Some(&3));
    assert!(!gens.contains_key(&vec![0x99; 20]));

    // Batched commit + generation fetch: empty, duplicates, missing IDs, non-standard ID lengths,
    // legacy generation == 0, unregistered project, and project isolation.
    assert!(
        meta.get_commits_with_generations_batch(&proj_a, &[])
            .await
            .unwrap()
            .is_empty()
    );
    let batch = meta
        .get_commits_with_generations_batch(
            &proj_a,
            &[
                c1_id.clone(),
                c3_id.clone(),
                c1_id.clone(),
                jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
                vec![0x99; jj_server_common::COMMIT_ID_LENGTH],
                vec![],
                vec![0x77; 32],
            ],
        )
        .await
        .unwrap();
    assert_eq!(batch.len(), 2);
    assert_eq!(batch.get(&c1_id), Some(&(c1.clone(), 1)));
    assert_eq!(batch.get(&c3_id), Some(&(c3.clone(), 3)));
    assert!(
        meta.get_commits_with_generations_batch(&proj_b, &[c1_id.clone(), c3_id.clone()])
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        meta.get_commits_with_generations_batch("unregistered-proj", std::slice::from_ref(&c1_id))
            .await
            .unwrap()
            .is_empty()
    );
    let legacy_gen0_id = vec![0x49; jj_server_common::COMMIT_ID_LENGTH];
    let legacy_gen0 = make_commit(&legacy_gen0_id, 0xa4, "legacy-gen-0\n");
    meta.put_commit(&proj_b, &legacy_gen0_id, &legacy_gen0, 0)
        .await
        .unwrap();
    let legacy_batch = meta
        .get_commits_with_generations_batch(&proj_b, &[legacy_gen0_id.clone(), c1_id.clone()])
        .await
        .unwrap();
    assert_eq!(legacy_batch.len(), 1);
    assert_eq!(legacy_batch.get(&legacy_gen0_id), Some(&(legacy_gen0, 0)));

    let page1 = meta.list_commit_ids(&proj_a, None, 2).await.unwrap();
    assert_eq!(page1.len(), 2);
    let page2 = meta
        .list_commit_ids(&proj_a, Some(&page1[1]), 10)
        .await
        .unwrap();
    assert_eq!(page2.len(), 1);
    let mut listed = [page1, page2].concat();
    listed.sort();
    let mut expected_cids = vec![c1_id.clone(), c2_id.clone(), c3_id.clone()];
    expected_cids.sort();
    assert_eq!(listed, expected_cids);

    // Incremental commit sync from `watermark0` returns all 3 commits across pages.
    let mut synced = Vec::new();
    let mut cursor = watermark0;
    loop {
        let (batch, next_tok, has_more) = meta
            .list_commit_ids_since(&proj_a, &cursor, 2)
            .await
            .unwrap();
        synced.extend(batch);
        cursor = next_tok;
        if !has_more {
            break;
        }
    }
    synced.sort();
    assert_eq!(synced, expected_cids);

    // Commit prefix resolution: single match (`0x30..`) and ambiguous (`0x10..`).
    let (min_30, max_30) = hex_prefix_byte_bounds("3030", jj_server_common::COMMIT_ID_LENGTH)
        .unwrap()
        .unwrap();
    assert_eq!(
        meta.resolve_commit_id_prefix(&proj_a, &min_30, &max_30)
            .await
            .unwrap(),
        vec![c3_id.clone()]
    );
    let (min_10, max_10) = hex_prefix_byte_bounds("10", jj_server_common::COMMIT_ID_LENGTH)
        .unwrap()
        .unwrap();
    assert_eq!(
        meta.resolve_commit_id_prefix(&proj_a, &min_10, &max_10)
            .await
            .unwrap()
            .len(),
        2
    );

    // 2. Trees: put/get/get_tree_page/find_existing_trees.
    let tree_id = vec![0x41; jj_server_common::TREE_ID_LENGTH];
    let entries = vec![
        TreeEntry {
            name: "alpha".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: vec![0x51; jj_server_common::FILE_ID_LENGTH],
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: Some(10),
                })),
            }),
            ..Default::default()
        },
        TreeEntry {
            name: "beta".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: vec![0x52; jj_server_common::FILE_ID_LENGTH],
                    executable: true,
                    copy_id: Vec::new(),
                    size_bytes: Some(20),
                })),
            }),
            ..Default::default()
        },
    ];
    meta.put_tree(&proj_a, &tree_id, &entries).await.unwrap();
    assert_eq!(
        meta.get_tree(&proj_a, &tree_id).await.unwrap(),
        Some(entries.clone())
    );
    assert!(meta.get_tree(&proj_b, &tree_id).await.unwrap().is_none());
    let tp1 = meta
        .get_tree_page(&proj_a, &tree_id, None, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tp1.len(), 1);
    assert_eq!(tp1[0].name, "alpha");
    let tp2 = meta
        .get_tree_page(&proj_a, &tree_id, Some("alpha"), 10)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tp2.len(), 1);
    assert_eq!(tp2[0].name, "beta");
    let existing_trees = meta
        .find_existing_trees(
            &proj_a,
            &[
                tree_id.clone(),
                vec![0x42; jj_server_common::TREE_ID_LENGTH],
            ],
        )
        .await
        .unwrap();
    assert_eq!(existing_trees, HashSet::from([tree_id]));

    // Legacy tree fields (`raw_git_mode` and `raw_git_order`) must round-trip intact through
    // both `get_tree` and paginated `get_tree_page` across every `MetadataStore` backend.
    let legacy_tree_id = vec![0x43; jj_server_common::TREE_ID_LENGTH];
    let legacy_entries = vec![
        TreeEntry {
            name: "alpha".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: vec![0x53; jj_server_common::FILE_ID_LENGTH],
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: Some(12),
                })),
            }),
            raw_git_mode: Some("100664".to_string()),
            raw_git_order: Some(1),
        },
        TreeEntry {
            name: "beta".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::TreeId(
                    jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
                )),
            }),
            raw_git_mode: Some("040000".to_string()),
            raw_git_order: Some(0),
        },
    ];
    meta.put_tree(&proj_a, &legacy_tree_id, &legacy_entries)
        .await
        .unwrap();
    assert_eq!(
        meta.get_tree(&proj_a, &legacy_tree_id).await.unwrap(),
        Some(legacy_entries.clone())
    );
    let legacy_page1 = meta
        .get_tree_page(&proj_a, &legacy_tree_id, None, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(legacy_page1, vec![legacy_entries[0].clone()]);
    let legacy_page2 = meta
        .get_tree_page(&proj_a, &legacy_tree_id, Some("alpha"), 10)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(legacy_page2, vec![legacy_entries[1].clone()]);

    // 3. Symlinks: put/get/find_existing_symlinks + project isolation.
    let sym_id = vec![0x61; jj_server_common::SYMLINK_ID_LENGTH];
    meta.put_symlink(&proj_a, &sym_id, "../target")
        .await
        .unwrap();
    assert_eq!(
        meta.get_symlink(&proj_a, &sym_id).await.unwrap().as_deref(),
        Some("../target")
    );
    assert!(meta.get_symlink(&proj_b, &sym_id).await.unwrap().is_none());
    let found_syms = meta
        .find_existing_symlinks(
            &proj_a,
            &[
                sym_id.clone(),
                vec![0x62; jj_server_common::SYMLINK_ID_LENGTH],
            ],
        )
        .await
        .unwrap();
    assert_eq!(found_syms, HashSet::from([sym_id]));

    // 4. Blob records: project-scoped visibility, global lookup, batch sizes, replica merge.
    let blob_id = vec![0x71; jj_server_common::FILE_ID_LENGTH];
    let rec = BlobRecord {
        blob_id: blob_id.clone(),
        content_size: 5,
        inline_content: Some(Bytes::from_static(b"hello")),
        primary_location: Some("loc-a".to_string()),
        replicated_locations: vec!["loc-a".to_string()],
    };
    meta.put_blob_record(&proj_a, &rec).await.unwrap();
    assert!(
        meta.get_blob_record(&proj_b, &blob_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        meta.get_global_blob_record(&blob_id)
            .await
            .unwrap()
            .is_some()
    );
    meta.add_blob_replica_location(&blob_id, "loc-b")
        .await
        .unwrap();
    meta.add_blob_replica_location(&blob_id, "loc-b")
        .await
        .unwrap();
    let fetched_rec = meta
        .get_blob_record(&proj_a, &blob_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fetched_rec.content_size, 5);
    assert_eq!(fetched_rec.primary_location.as_deref(), Some("loc-a"));
    assert_eq!(
        fetched_rec.replicated_locations,
        vec!["loc-a".to_string(), "loc-b".to_string()]
    );

    // Batch sizes: unknown IDs and other projects' blobs are left out, and an ID may repeat.
    let blob_b_id = vec![0x73; jj_server_common::FILE_ID_LENGTH];
    let rec_b = BlobRecord {
        blob_id: blob_b_id.clone(),
        content_size: 3,
        inline_content: Some(Bytes::from_static(b"bye")),
        primary_location: Some("loc-a".to_string()),
        replicated_locations: vec!["loc-a".to_string()],
    };
    meta.put_blob_record(&proj_b, &rec_b).await.unwrap();
    let ids = [
        blob_id.clone(),
        vec![0x72; jj_server_common::FILE_ID_LENGTH],
        blob_b_id.clone(),
        blob_id.clone(),
    ];
    assert_eq!(
        meta.get_blob_sizes_batch(&proj_a, &ids).await.unwrap(),
        HashMap::from([(blob_id.clone(), 5)])
    );
    assert_eq!(
        meta.get_blob_sizes_batch(&proj_b, &ids).await.unwrap(),
        HashMap::from([(blob_b_id, 3)])
    );

    // Spanner and PostgreSQL split the IDs into queries of 5,000: have a known ID in each.
    let mut many: Vec<Vec<u8>> = (0u32..12_000)
        .map(|i| {
            let mut id = vec![0xee; jj_server_common::FILE_ID_LENGTH];
            id[..4].copy_from_slice(&i.to_be_bytes());
            id
        })
        .collect();
    let mut expected = HashMap::new();
    for (position, byte, content) in [(0, 0x74, "a"), (5_000, 0x75, "bb"), (11_999, 0x76, "ccc")] {
        let id = vec![byte; jj_server_common::FILE_ID_LENGTH];
        let rec = BlobRecord {
            blob_id: id.clone(),
            content_size: content.len() as u64,
            inline_content: Some(Bytes::from_static(content.as_bytes())),
            ..rec_b.clone()
        };
        meta.put_blob_record(&proj_a, &rec).await.unwrap();
        many[position] = id.clone();
        expected.insert(id, rec.content_size);
    }
    assert_eq!(
        meta.get_blob_sizes_batch(&proj_a, &many).await.unwrap(),
        expected
    );
}

/// Parameterized contract test pinning first-writer-wins immutability ("same id, different
/// bytes, first wins") for every immutable content-addressed entity across all [`MetadataStore`]
/// backends: commits, trees, symlinks, blob records, views, operations, and atomic publication.
pub(crate) async fn run_first_writer_wins_contract_tests(meta: &dyn MetadataStore) {
    let tag = uuid::Uuid::new_v4().simple().to_string();
    let proj_id = format!("ct-fww-proj-{}", &tag[..8]);
    let repo_id = format!("ct-fww-repo-{}", &tag[..8]);
    meta.register_repo_in_project(&repo_id, &proj_id, None)
        .await
        .unwrap();

    // 1. Commits: same commit_id, different commit bytes and generation -> first write wins.
    let commit_id = vec![0x91; jj_server_common::COMMIT_ID_LENGTH];
    let first_commit = Commit {
        commit_id: commit_id.clone(),
        change_id: vec![0x11; jj_server_common::CHANGE_ID_LENGTH],
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        description: "first commit\n".to_string(),
        ..Default::default()
    };
    let second_commit = Commit {
        commit_id: commit_id.clone(),
        change_id: vec![0x22; jj_server_common::CHANGE_ID_LENGTH],
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        description: "second commit\n".to_string(),
        ..Default::default()
    };
    meta.put_commit(&proj_id, &commit_id, &first_commit, 3)
        .await
        .unwrap();
    meta.put_commit(&proj_id, &commit_id, &second_commit, 99)
        .await
        .unwrap();
    assert_eq!(
        meta.get_commit_with_generation(&proj_id, &commit_id)
            .await
            .unwrap(),
        Some((first_commit, 3)),
        "{}: commit must keep first write",
        meta.backend_name()
    );

    // 2. Trees: same tree_id, different entry bytes / extra entry / empty slice -> first write wins.
    let tree_id = vec![0x92; jj_server_common::TREE_ID_LENGTH];
    let make_file_entry = |name: &str, fill: u8, size: u64| TreeEntry {
        name: name.to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: vec![fill; jj_server_common::FILE_ID_LENGTH],
                executable: false,
                copy_id: Vec::new(),
                size_bytes: Some(size),
            })),
        }),
        ..Default::default()
    };
    let first_tree = vec![
        make_file_entry("a.txt", 0xa1, 10),
        make_file_entry("b.txt", 0xa2, 20),
    ];
    let second_tree = vec![
        make_file_entry("a.txt", 0xff, 999),
        make_file_entry("c.txt", 0xfe, 888),
    ];
    meta.put_tree(&proj_id, &tree_id, &first_tree)
        .await
        .unwrap();
    meta.put_tree(&proj_id, &tree_id, &second_tree)
        .await
        .unwrap();
    meta.put_tree(&proj_id, &tree_id, &[]).await.unwrap();
    assert_eq!(
        meta.get_tree(&proj_id, &tree_id).await.unwrap(),
        Some(first_tree),
        "{}: tree must keep first write",
        meta.backend_name()
    );

    // 3. Symlinks: same symlink_id, different target -> first write wins.
    let sym_id = vec![0x93; jj_server_common::SYMLINK_ID_LENGTH];
    meta.put_symlink(&proj_id, &sym_id, "../first-target")
        .await
        .unwrap();
    meta.put_symlink(&proj_id, &sym_id, "../second-target")
        .await
        .unwrap();
    assert_eq!(
        meta.get_symlink(&proj_id, &sym_id)
            .await
            .unwrap()
            .as_deref(),
        Some("../first-target"),
        "{}: symlink must keep first write",
        meta.backend_name()
    );

    // 4. Blob records: same blob_id, different size/inline/primary -> first immutable fields win
    // while replica locations merge.
    let blob_id = vec![0x94; jj_server_common::FILE_ID_LENGTH];
    let first_blob = BlobRecord {
        blob_id: blob_id.clone(),
        content_size: 5,
        inline_content: Some(Bytes::from_static(b"first")),
        primary_location: Some("loc-first".to_string()),
        replicated_locations: vec!["loc-first".to_string()],
    };
    let second_blob = BlobRecord {
        blob_id: blob_id.clone(),
        content_size: 99,
        inline_content: Some(Bytes::from_static(b"second-bytes")),
        primary_location: Some("loc-second".to_string()),
        replicated_locations: vec!["loc-second".to_string()],
    };
    meta.put_blob_record(&proj_id, &first_blob).await.unwrap();
    meta.put_blob_record(&proj_id, &second_blob).await.unwrap();
    let stored_blob = meta
        .get_blob_record(&proj_id, &blob_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored_blob.content_size,
        5,
        "{}: blob content_size must keep first write",
        meta.backend_name()
    );
    assert_eq!(
        stored_blob.inline_content,
        Some(Bytes::from_static(b"first")),
        "{}: blob inline_content must keep first write",
        meta.backend_name()
    );
    assert_eq!(
        stored_blob.primary_location.as_deref(),
        Some("loc-first"),
        "{}: blob primary_location must keep first write",
        meta.backend_name()
    );
    assert_eq!(
        stored_blob.replicated_locations,
        vec!["loc-first".to_string(), "loc-second".to_string()],
        "{}: blob replicated_locations must merge",
        meta.backend_name()
    );

    // 5. Views (`put_view`): same view_id, different bytes -> first write wins.
    let view_id = vec![0x95; jj_server_common::VIEW_ID_LENGTH];
    let first_view = View {
        head_ids: vec![vec![0x11; jj_server_common::COMMIT_ID_LENGTH]],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let second_view = View {
        head_ids: vec![vec![0x22; jj_server_common::COMMIT_ID_LENGTH]],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    meta.put_view(&repo_id, &view_id, &first_view)
        .await
        .unwrap();
    meta.put_view(&repo_id, &view_id, &second_view)
        .await
        .unwrap();
    assert_eq!(
        meta.get_view(&repo_id, &view_id).await.unwrap(),
        Some(first_view.clone()),
        "{}: put_view must keep first write",
        meta.backend_name()
    );

    // 6. Operations (`put_operation`) + `publish_operation_atomic` against existing view/op:
    // preserves first-written view and op bytes while advancing heads and setting Published=true.
    let root_op = jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec();
    let op_id = vec![0x96; jj_server_common::OPERATION_ID_LENGTH];
    let first_op = Operation {
        view_id: view_id.clone(),
        parents: vec![root_op.clone()],
        metadata: Some(OperationMetadata {
            description: "first op".to_string(),
            ..Default::default()
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    let second_op = Operation {
        view_id: view_id.clone(),
        parents: vec![root_op.clone()],
        metadata: Some(OperationMetadata {
            description: "second op".to_string(),
            ..Default::default()
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    meta.put_operation(&repo_id, &op_id, &first_op)
        .await
        .unwrap();
    meta.put_operation(&repo_id, &op_id, &second_op)
        .await
        .unwrap();
    assert_eq!(
        meta.get_operation(&repo_id, &op_id).await.unwrap(),
        Some(first_op.clone()),
        "{}: put_operation must keep first write",
        meta.backend_name()
    );

    let heads_after_pub = meta
        .publish_operation_atomic(
            &repo_id,
            &view_id,
            &second_view,
            &op_id,
            &second_op,
            std::slice::from_ref(&root_op),
        )
        .await
        .unwrap();
    assert_eq!(heads_after_pub.heads, vec![op_id.clone()]);
    assert_eq!(
        meta.get_view(&repo_id, &view_id).await.unwrap(),
        Some(first_view.clone()),
        "{}: publish_operation_atomic must not overwrite existing view",
        meta.backend_name()
    );
    assert_eq!(
        meta.get_operation(&repo_id, &op_id).await.unwrap(),
        Some(first_op.clone()),
        "{}: publish_operation_atomic must not overwrite existing unpublished op",
        meta.backend_name()
    );

    // 7. `publish_operation_atomic` for brand-new view/op, then retry/overwrite attempts after
    // publishing must preserve the first-written bytes and never resurrect superseded heads.
    let view2_id = vec![0x97; jj_server_common::VIEW_ID_LENGTH];
    let op2_id = vec![0x98; jj_server_common::OPERATION_ID_LENGTH];
    let view2_first = View {
        head_ids: vec![vec![0x33; jj_server_common::COMMIT_ID_LENGTH]],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let view2_alt = View {
        head_ids: vec![vec![0x44; jj_server_common::COMMIT_ID_LENGTH]],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::new(),
        remote_bookmarks: HashMap::new(),
    };
    let op2_first = Operation {
        view_id: view2_id.clone(),
        parents: vec![op_id.clone()],
        metadata: Some(OperationMetadata {
            description: "op2 first".to_string(),
            ..Default::default()
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    let op2_alt = Operation {
        view_id: view2_id.clone(),
        parents: vec![op_id.clone()],
        metadata: Some(OperationMetadata {
            description: "op2 alt".to_string(),
            ..Default::default()
        }),
        commit_predecessors: Vec::new(),
        commit_predecessors_set: true,
    };
    let heads2 = meta
        .publish_operation_atomic(
            &repo_id,
            &view2_id,
            &view2_first,
            &op2_id,
            &op2_first,
            std::slice::from_ref(&op_id),
        )
        .await
        .unwrap();
    assert_eq!(heads2.heads, vec![op2_id.clone()]);

    // Retrying publish_operation_atomic on already-published op_id (superseded) and op2_id
    // with altered payloads must keep original bytes and op heads intact.
    let retry_superseded = meta
        .publish_operation_atomic(
            &repo_id,
            &view_id,
            &second_view,
            &op_id,
            &second_op,
            std::slice::from_ref(&root_op),
        )
        .await
        .unwrap();
    assert_eq!(retry_superseded.heads, vec![op2_id.clone()]);
    let retry_current = meta
        .publish_operation_atomic(
            &repo_id,
            &view2_id,
            &view2_alt,
            &op2_id,
            &op2_alt,
            std::slice::from_ref(&op_id),
        )
        .await
        .unwrap();
    assert_eq!(retry_current.heads, vec![op2_id.clone()]);
    meta.put_view(&repo_id, &view2_id, &view2_alt)
        .await
        .unwrap();
    meta.put_operation(&repo_id, &op2_id, &op2_alt)
        .await
        .unwrap();
    assert_eq!(
        meta.get_view(&repo_id, &view2_id).await.unwrap(),
        Some(view2_first),
        "{}: published view must keep first write",
        meta.backend_name()
    );
    assert_eq!(
        meta.get_operation(&repo_id, &op2_id).await.unwrap(),
        Some(op2_first),
        "{}: published operation must keep first write",
        meta.backend_name()
    );
}

/// Parameterized contract suite exercising multi-row batch writes (`put_blob_records_batch`,
/// `put_symlinks_batch`, `put_trees_batch`, `put_commits_batch`) against any [`MetadataStore`]:
/// empty batches, in-batch duplicates, partial pre-existing overlap, idempotent replays,
/// wide-tree interleaving, blob location merging, and 500-commit generation chains.
pub(crate) async fn run_batch_write_metadata_contract_tests(meta: &dyn MetadataStore) {
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let proj_a = format!("batch-a-{suffix}");
    let proj_b = format!("batch-b-{suffix}");
    meta.register_project(&proj_a, None).await.unwrap();
    meta.register_project(&proj_b, None).await.unwrap();

    // 0. Empty batches are clean no-ops.
    meta.put_blob_records_batch(&proj_a, &[]).await.unwrap();
    meta.put_symlinks_batch(&proj_a, &[]).await.unwrap();
    meta.put_trees_batch(&proj_a, &[]).await.unwrap();
    meta.put_commits_batch(&proj_a, &[]).await.unwrap();

    // 1. Symlinks batch: duplicates inside one batch + partial overlap + idempotent replay.
    let sym_pre = vec![0x10; jj_server_common::SYMLINK_ID_LENGTH];
    let sym_new_1 = vec![0x11; jj_server_common::SYMLINK_ID_LENGTH];
    let sym_new_2 = vec![0x12; jj_server_common::SYMLINK_ID_LENGTH];
    meta.put_symlink(&proj_a, &sym_pre, "../pre-existing")
        .await
        .unwrap();
    let sym_batch = vec![
        (sym_pre.as_slice(), "../should-not-overwrite"),
        (sym_new_1.as_slice(), "../first-in-batch"),
        (sym_new_1.as_slice(), "../dup-in-batch"),
        (sym_new_2.as_slice(), "../second-new"),
    ];
    meta.put_symlinks_batch(&proj_a, &sym_batch).await.unwrap();
    meta.put_symlinks_batch(&proj_a, &sym_batch).await.unwrap();
    assert_eq!(
        meta.get_symlink(&proj_a, &sym_pre)
            .await
            .unwrap()
            .as_deref(),
        Some("../pre-existing"),
        "{}: put_symlinks_batch must preserve pre-existing symlink",
        meta.backend_name()
    );
    assert_eq!(
        meta.get_symlink(&proj_a, &sym_new_1)
            .await
            .unwrap()
            .as_deref(),
        Some("../first-in-batch"),
        "{}: put_symlinks_batch must keep first duplicate in batch",
        meta.backend_name()
    );
    assert_eq!(
        meta.get_symlink(&proj_a, &sym_new_2)
            .await
            .unwrap()
            .as_deref(),
        Some("../second-new"),
        "{}: put_symlinks_batch must persist all unique symlinks",
        meta.backend_name()
    );

    // 2. Blob records batch: inline + out-of-line + duplicate IDs inside one batch +
    //    pre-existing partial overlap + cross-project linking + replicated_locations merge.
    let mut blob_pre = vec![0x20; jj_server_common::FILE_ID_LENGTH];
    blob_pre[..8].copy_from_slice(&suffix.as_bytes()[..8]);
    let mut blob_inline = vec![0x21; jj_server_common::FILE_ID_LENGTH];
    blob_inline[..8].copy_from_slice(&suffix.as_bytes()[..8]);
    let mut blob_dup = vec![0x22; jj_server_common::FILE_ID_LENGTH];
    blob_dup[..8].copy_from_slice(&suffix.as_bytes()[..8]);
    let mut blob_fresh = vec![0x23; jj_server_common::FILE_ID_LENGTH];
    blob_fresh[..8].copy_from_slice(&suffix.as_bytes()[..8]);

    meta.put_blob_record(
        &proj_a,
        &BlobRecord {
            blob_id: blob_pre.clone(),
            content_size: 12,
            inline_content: None,
            primary_location: Some("gs://origin".to_string()),
            replicated_locations: vec!["gs://origin".to_string()],
        },
    )
    .await
    .unwrap();

    let blob_batch = vec![
        BlobRecord {
            blob_id: blob_pre.clone(),
            content_size: 999,
            inline_content: Some(Bytes::from_static(b"0123456789ab")),
            primary_location: Some("gs://should-not-win".to_string()),
            replicated_locations: vec![
                "gs://replica-z".to_string(),
                "gs://origin".to_string(),
                "gs://replica-a".to_string(),
            ],
        },
        BlobRecord {
            blob_id: blob_inline.clone(),
            content_size: 4,
            inline_content: Some(Bytes::from_static(b"tiny")),
            primary_location: None,
            replicated_locations: Vec::new(),
        },
        BlobRecord {
            blob_id: blob_dup.clone(),
            content_size: 7,
            inline_content: None,
            primary_location: None,
            replicated_locations: vec!["gs://loc-b".to_string()],
        },
        BlobRecord {
            blob_id: blob_dup.clone(),
            content_size: 77,
            inline_content: Some(Bytes::from_static(b"1234567")),
            primary_location: Some("gs://loc-a".to_string()),
            replicated_locations: vec!["gs://loc-a".to_string(), "gs://loc-b".to_string()],
        },
        BlobRecord {
            blob_id: blob_fresh.clone(),
            content_size: 20,
            inline_content: None,
            primary_location: Some("s3://bucket/\"quoted\"".to_string()),
            replicated_locations: vec!["s3://bucket/\"quoted\"".to_string()],
        },
    ];
    meta.put_blob_records_batch(&proj_a, &blob_batch)
        .await
        .unwrap();
    // Idempotent repeat batch write.
    meta.put_blob_records_batch(&proj_a, &blob_batch)
        .await
        .unwrap();

    let got_pre = meta
        .get_blob_record(&proj_a, &blob_pre)
        .await
        .unwrap()
        .expect("pre-existing blob must remain visible");
    assert_eq!(got_pre.content_size, 12);
    assert_eq!(got_pre.primary_location.as_deref(), Some("gs://origin"));
    assert_eq!(
        got_pre.inline_content,
        Some(Bytes::from_static(b"0123456789ab")),
        "{}: absent inline_content should be populated on merge",
        meta.backend_name()
    );
    let assert_locations_eq = |actual: &[String], expected: &[&str], label: &str| {
        assert_eq!(
            actual.len(),
            expected.len(),
            "{}: {label} replicated_locations must be deduplicated (got {actual:?})",
            meta.backend_name()
        );
        let mut sorted_actual = actual.to_vec();
        sorted_actual.sort();
        let mut sorted_expected: Vec<String> = expected.iter().map(|s| (*s).to_string()).collect();
        sorted_expected.sort();
        assert_eq!(
            sorted_actual,
            sorted_expected,
            "{}: {label} replicated_locations mismatch",
            meta.backend_name()
        );
    };
    assert_locations_eq(
        &got_pre.replicated_locations,
        &["gs://origin", "gs://replica-a", "gs://replica-z"],
        "pre-existing blob",
    );

    // Updating an already-inlined blob with new primary/replica locations and conflicting
    // inline_content must preserve the existing inline_content bytes (first-writer-wins) while
    // merging primary_location and replicated_locations.
    meta.put_blob_records_batch(
        &proj_a,
        &[BlobRecord {
            blob_id: blob_inline.clone(),
            content_size: 404,
            inline_content: Some(Bytes::from_static(b"NOPE")),
            primary_location: Some("gs://inline-primary".to_string()),
            replicated_locations: vec![
                "gs://inline-replica-b".to_string(),
                "gs://inline-replica-a".to_string(),
            ],
        }],
    )
    .await
    .unwrap();
    let got_inline = meta
        .get_blob_record(&proj_a, &blob_inline)
        .await
        .unwrap()
        .expect("inline blob must exist");
    assert_eq!(got_inline.content_size, 4);
    assert_eq!(got_inline.inline_content, Some(Bytes::from_static(b"tiny")));
    assert_eq!(
        got_inline.primary_location.as_deref(),
        Some("gs://inline-primary")
    );
    assert_locations_eq(
        &got_inline.replicated_locations,
        &["gs://inline-replica-a", "gs://inline-replica-b"],
        "inline blob",
    );

    let got_dup = meta
        .get_blob_record(&proj_a, &blob_dup)
        .await
        .unwrap()
        .expect("in-batch duplicate blob must merge cleanly");
    assert_eq!(got_dup.content_size, 7);
    assert_eq!(got_dup.primary_location.as_deref(), Some("gs://loc-a"));
    assert_eq!(got_dup.inline_content, Some(Bytes::from_static(b"1234567")));
    assert_locations_eq(
        &got_dup.replicated_locations,
        &["gs://loc-a", "gs://loc-b"],
        "in-batch duplicate blob",
    );

    let got_fresh = meta
        .get_blob_record(&proj_a, &blob_fresh)
        .await
        .unwrap()
        .expect("fresh blob must exist");
    assert_eq!(
        got_fresh.replicated_locations,
        vec!["s3://bucket/\"quoted\"".to_string()]
    );

    // Cross-project batch link of an already-existing global blob grants proj_b ownership
    // without leaking other proj_a blobs.
    meta.put_blob_records_batch(
        &proj_b,
        &[BlobRecord {
            blob_id: blob_pre.clone(),
            content_size: 12,
            inline_content: None,
            primary_location: Some("gs://origin".to_string()),
            replicated_locations: vec!["gs://origin".to_string()],
        }],
    )
    .await
    .unwrap();
    let got_pre_b = meta
        .get_blob_record(&proj_b, &blob_pre)
        .await
        .unwrap()
        .expect("cross-project batch link must make blob visible in proj_b");
    assert_eq!(got_pre_b.content_size, 12);
    assert_eq!(got_pre_b.primary_location.as_deref(), Some("gs://origin"));
    assert_eq!(
        got_pre_b.inline_content,
        Some(Bytes::from_static(b"0123456789ab"))
    );
    assert_locations_eq(
        &got_pre_b.replicated_locations,
        &["gs://origin", "gs://replica-a", "gs://replica-z"],
        "cross-project linked blob",
    );
    assert!(
        meta.get_blob_record(&proj_b, &blob_fresh)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        meta.get_symlink(&proj_b, &sym_new_1)
            .await
            .unwrap()
            .is_none(),
        "{}: batch-written symlinks must stay isolated to proj_a",
        meta.backend_name()
    );
    assert!(matches!(
        meta.put_blob_records_batch(
            &proj_a,
            &[BlobRecord {
                blob_id: vec![0x2f; jj_server_common::FILE_ID_LENGTH],
                content_size: (i64::MAX as u64) + 1,
                inline_content: None,
                primary_location: None,
                replicated_locations: Vec::new(),
            }],
        )
        .await,
        Err(StoreError::InvalidArgument(_))
    ));

    // 3. Trees batch: empty tree + leaf trees + wide tree (> 1_000 entries) interleaved +
    //    parent tree referencing leaves and wide tree + duplicates + partial overlap.
    let tree_pre = vec![0x30; jj_server_common::TREE_ID_LENGTH];
    let tree_empty = vec![0x31; jj_server_common::TREE_ID_LENGTH];
    let tree_leaf = vec![0x32; jj_server_common::TREE_ID_LENGTH];
    let tree_wide = vec![0x33; jj_server_common::TREE_ID_LENGTH];
    let tree_parent = vec![0x34; jj_server_common::TREE_ID_LENGTH];

    let pre_entries = vec![TreeEntry {
        name: "keep.txt".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: blob_inline.clone(),
                executable: false,
                copy_id: Vec::new(),
                size_bytes: Some(4),
            })),
        }),
        ..Default::default()
    }];
    meta.put_tree(&proj_a, &tree_pre, &pre_entries)
        .await
        .unwrap();

    let leaf_entries = vec![TreeEntry {
        name: "a.txt".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: blob_inline.clone(),
                executable: false,
                copy_id: Vec::new(),
                size_bytes: Some(4),
            })),
        }),
        ..Default::default()
    }];
    let leaf_entries_alt = vec![TreeEntry {
        name: "alt.txt".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: blob_inline.clone(),
                executable: false,
                copy_id: Vec::new(),
                size_bytes: Some(4),
            })),
        }),
        ..Default::default()
    }];
    let wide_entries: Vec<TreeEntry> = (0..1_050usize)
        .map(|i| TreeEntry {
            name: format!("entry_{i:04}.txt"),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: blob_inline.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: Some(4),
                })),
            }),
            ..Default::default()
        })
        .collect();
    let parent_entries = vec![
        TreeEntry {
            name: "empty".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::TreeId(tree_empty.clone())),
            }),
            ..Default::default()
        },
        TreeEntry {
            name: "leaf".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::TreeId(tree_leaf.clone())),
            }),
            ..Default::default()
        },
        TreeEntry {
            name: "wide".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::TreeId(tree_wide.clone())),
            }),
            ..Default::default()
        },
    ];

    let tree_dup_names = vec![0x35; jj_server_common::TREE_ID_LENGTH];
    let dup_name_entries = vec![
        TreeEntry {
            name: "z.txt".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: blob_inline.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: Some(4),
                })),
            }),
            ..Default::default()
        },
        TreeEntry {
            name: "a.txt".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: blob_inline.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: Some(4),
                })),
            }),
            ..Default::default()
        },
        TreeEntry {
            name: "a.txt".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: blob_fresh.clone(),
                    executable: true,
                    copy_id: Vec::new(),
                    size_bytes: Some(20),
                })),
            }),
            ..Default::default()
        },
    ];
    let expected_dup_name_entries = vec![dup_name_entries[1].clone(), dup_name_entries[0].clone()];

    let tree_batch: Vec<(&[u8], &[TreeEntry])> = vec![
        (tree_pre.as_slice(), leaf_entries_alt.as_slice()),
        (tree_empty.as_slice(), &[]),
        (tree_leaf.as_slice(), leaf_entries.as_slice()),
        (tree_leaf.as_slice(), leaf_entries_alt.as_slice()),
        (tree_wide.as_slice(), wide_entries.as_slice()),
        (tree_parent.as_slice(), parent_entries.as_slice()),
        (tree_dup_names.as_slice(), dup_name_entries.as_slice()),
    ];
    meta.put_trees_batch(&proj_a, &tree_batch).await.unwrap();
    // Idempotent repeat batch write.
    meta.put_trees_batch(&proj_a, &tree_batch).await.unwrap();

    assert_eq!(
        meta.get_tree(&proj_a, &tree_pre).await.unwrap(),
        Some(pre_entries)
    );
    assert_eq!(
        meta.get_tree(&proj_a, &tree_empty).await.unwrap(),
        Some(Vec::new())
    );
    assert_eq!(
        meta.get_tree(&proj_a, &tree_leaf).await.unwrap(),
        Some(leaf_entries)
    );
    assert_eq!(
        meta.get_tree(&proj_a, &tree_dup_names).await.unwrap(),
        Some(expected_dup_name_entries),
        "{}: put_trees_batch must keep first duplicate entry.name and sort by UTF-8 bytes",
        meta.backend_name()
    );
    let fetched_wide = meta
        .get_tree(&proj_a, &tree_wide)
        .await
        .unwrap()
        .expect("wide tree must exist");
    assert_eq!(fetched_wide, wide_entries);
    assert_eq!(
        meta.get_tree(&proj_a, &tree_parent).await.unwrap(),
        Some(parent_entries)
    );
    assert!(
        meta.get_tree(&proj_b, &tree_leaf).await.unwrap().is_none(),
        "{}: batch-written trees must stay isolated to proj_a",
        meta.backend_name()
    );

    // 4. Commits batch: 500-commit linear chain + duplicates + partial pre-existing overlap +
    //    generation monotonicity + idempotent repeat.
    let mut chain_ids: Vec<Vec<u8>> = Vec::with_capacity(500);
    let mut chain_commits: Vec<Commit> = Vec::with_capacity(500);
    for i in 0u64..500 {
        let mut cid = vec![0x40; jj_server_common::COMMIT_ID_LENGTH];
        cid[12..20].copy_from_slice(&i.to_be_bytes());
        let parent_id = if i == 0 {
            jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()
        } else {
            chain_ids[(i - 1) as usize].clone()
        };
        let commit = Commit {
            commit_id: cid.clone(),
            change_id: vec![0x41; jj_server_common::CHANGE_ID_LENGTH],
            parent_commit_ids: vec![parent_id],
            root_tree_id: vec![tree_parent.clone()],
            description: format!("chain-{i}"),
            ..Default::default()
        };
        chain_ids.push(cid);
        chain_commits.push(commit);
    }

    let wm_before = meta.current_commit_watermark(&proj_a).await.unwrap();
    // Seed first 50 commits before batching 25..500 (overlapping 25..50 with altered descriptions).
    let pre_batch: Vec<(&[u8], &Commit, u64)> = (0..50usize)
        .map(|i| (chain_ids[i].as_slice(), &chain_commits[i], (i as u64) + 1))
        .collect();
    meta.put_commits_batch(&proj_a, &pre_batch).await.unwrap();
    let wm_after_pre = meta.current_commit_watermark(&proj_a).await.unwrap();

    let mut alt_commit = chain_commits[30].clone();
    alt_commit.description = "should-not-overwrite".to_string();
    let mut main_batch: Vec<(&[u8], &Commit, u64)> = Vec::with_capacity(477);
    main_batch.push((chain_ids[30].as_slice(), &alt_commit, 999));
    for i in 25..500usize {
        main_batch.push((chain_ids[i].as_slice(), &chain_commits[i], (i as u64) + 1));
    }
    // Duplicate of commit 499 with different description/generation inside the same batch.
    let mut dup_tail = chain_commits[499].clone();
    dup_tail.description = "dup-tail".to_string();
    main_batch.push((chain_ids[499].as_slice(), &dup_tail, 9999));

    meta.put_commits_batch(&proj_a, &main_batch).await.unwrap();
    let wm_after_main = meta.current_commit_watermark(&proj_a).await.unwrap();
    // Idempotent repeat.
    meta.put_commits_batch(&proj_a, &main_batch).await.unwrap();

    // Verify incremental commit sync watermarks paginate cleanly across batch boundaries.
    let collect_since = |start: Vec<u8>| async {
        let mut collected = Vec::new();
        let mut cursor = start;
        loop {
            let (page, next, has_more) = meta
                .list_commit_ids_since(&proj_a, &cursor, 73)
                .await
                .unwrap();
            collected.extend(page);
            cursor = next;
            if !has_more {
                break;
            }
        }
        collected
    };
    let all_synced = collect_since(wm_before).await;
    let expected_all: HashSet<Vec<u8>> = chain_ids.iter().cloned().collect();
    assert_eq!(
        all_synced.len(),
        500,
        "{}: list_commit_ids_since from initial watermark must yield 500 unique commits",
        meta.backend_name()
    );
    assert_eq!(
        all_synced.into_iter().collect::<HashSet<_>>(),
        expected_all,
        "{}: list_commit_ids_since from initial watermark missed commits",
        meta.backend_name()
    );
    let delta_synced: HashSet<Vec<u8>> = collect_since(wm_after_pre).await.into_iter().collect();
    for cid in &chain_ids[50..] {
        assert!(
            delta_synced.contains(cid),
            "{}: list_commit_ids_since after pre_batch missed commit {}",
            meta.backend_name(),
            hex::encode(cid)
        );
    }
    let after_repeat = collect_since(wm_after_main).await;
    assert!(
        after_repeat.iter().all(|cid| expected_all.contains(cid)),
        "{}: unexpected commit IDs after idempotent repeat",
        meta.backend_name()
    );
    if meta.backend_name() != "postgres" {
        assert!(
            after_repeat.is_empty(),
            "{}: idempotent repeat must not re-emit commits past fresh watermark",
            meta.backend_name()
        );
    }

    let gens = meta
        .get_commit_generations(&proj_a, &chain_ids)
        .await
        .unwrap();
    assert_eq!(
        gens.len(),
        500,
        "{}: all 500 commits must be stored",
        meta.backend_name()
    );
    for (i, cid) in chain_ids.iter().enumerate() {
        assert_eq!(
            gens.get(cid.as_slice()).copied(),
            Some((i as u64) + 1),
            "{}: commit {i} generation mismatch",
            meta.backend_name()
        );
    }
    assert_eq!(
        meta.get_commit(&proj_a, &chain_ids[30])
            .await
            .unwrap()
            .unwrap()
            .description,
        "chain-30",
        "{}: pre-existing commit must keep first write",
        meta.backend_name()
    );
    assert_eq!(
        meta.get_commit(&proj_a, &chain_ids[499])
            .await
            .unwrap()
            .unwrap()
            .description,
        "chain-499",
        "{}: duplicate commit in batch must keep first write",
        meta.backend_name()
    );
    assert!(
        meta.get_commit(&proj_b, &chain_ids[0])
            .await
            .unwrap()
            .is_none(),
        "{}: batch-written commits must stay isolated to proj_a",
        meta.backend_name()
    );
    let overflow_cid = vec![0x4f; jj_server_common::COMMIT_ID_LENGTH];
    assert!(matches!(
        meta.put_commits_batch(
            &proj_a,
            &[(
                overflow_cid.as_slice(),
                &chain_commits[0],
                (i64::MAX as u64) + 1
            )],
        )
        .await,
        Err(StoreError::InvalidArgument(_))
    ));
}

#[test]
fn merge_blob_records_by_id_merges_fields_and_optionally_sorts_by_id() {
    let b_hi = vec![0x20; jj_server_common::FILE_ID_LENGTH];
    let b_lo = vec![0x10; jj_server_common::FILE_ID_LENGTH];
    let merged = super::super::merge_blob_records_by_id(
        &[
            BlobRecord {
                blob_id: b_hi.clone(),
                content_size: 5,
                inline_content: None,
                primary_location: None,
                replicated_locations: vec!["gs://z".to_string(), "gs://a".to_string()],
            },
            BlobRecord {
                blob_id: b_lo.clone(),
                content_size: 3,
                inline_content: Some(Bytes::from_static(b"abc")),
                primary_location: Some("gs://p1".to_string()),
                replicated_locations: vec!["gs://p1".to_string()],
            },
            BlobRecord {
                blob_id: b_hi.clone(),
                content_size: 99,
                inline_content: Some(Bytes::from_static(b"hello")),
                primary_location: Some("gs://p2".to_string()),
                replicated_locations: vec!["gs://m".to_string(), "gs://a".to_string()],
            },
        ],
        true,
    );
    assert_eq!(merged.len(), 2);
    assert_eq!(merged[0].blob_id, b_lo);
    assert_eq!(merged[1].blob_id, b_hi);
    assert_eq!(merged[1].content_size, 5);
    assert_eq!(merged[1].inline_content, Some(Bytes::from_static(b"hello")));
    assert_eq!(merged[1].primary_location.as_deref(), Some("gs://p2"));
    assert_eq!(
        merged[1].replicated_locations,
        vec![
            "gs://a".to_string(),
            "gs://m".to_string(),
            "gs://z".to_string()
        ]
    );
}

/// Parameterized contract suite exercising content-addressed blob writes, range reads,
/// streaming reads, and temp-file uploads against any [`BlobStore`] implementation.
pub(crate) async fn run_blob_store_contract_tests(blobs: Arc<dyn BlobStore>) {
    let payload = Bytes::from_static(b"0123456789abcdef");
    let blob_id = vec![0x81; jj_server_common::FILE_ID_LENGTH];
    let absent_id = vec![0x82; jj_server_common::FILE_ID_LENGTH];

    assert!(
        blobs
            .get_blob_range(&absent_id, 0, None)
            .await
            .unwrap()
            .is_none()
    );
    blobs.put_blob(&blob_id, payload.clone()).await.unwrap();
    // Idempotent overwrite with identical content succeeds.
    blobs.put_blob(&blob_id, payload.clone()).await.unwrap();

    assert_eq!(
        blobs.get_blob_range(&blob_id, 0, None).await.unwrap(),
        Some(payload.clone())
    );
    assert_eq!(
        blobs.get_blob_range(&blob_id, 4, Some(6)).await.unwrap(),
        Some(Bytes::from_static(b"456789"))
    );
    assert_eq!(
        blobs.get_blob_range(&blob_id, 16, Some(4)).await.unwrap(),
        Some(Bytes::new())
    );
    assert!(matches!(
        blobs.get_blob_range(&blob_id, 17, Some(1)).await,
        Err(StoreError::OutOfRange(_))
    ));

    // Streaming range read reconstructs the requested slice.
    let record = BlobRecord {
        blob_id: blob_id.clone(),
        content_size: payload.len() as u64,
        inline_content: None,
        primary_location: Some(blobs.location_id().to_string()),
        replicated_locations: vec![blobs.location_id().to_string()],
    };
    let mut rx = blobs
        .clone()
        .get_blob_range_stream(record, 2, Some(8))
        .await
        .unwrap()
        .expect("stored blob stream must exist");
    let mut streamed = Vec::new();
    while let Some(chunk) = rx.recv().await {
        streamed.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(streamed, b"23456789");

    super::ranges::run_blob_range_contract_tests(blobs.clone()).await;

    // Temp-file upload roundtrips identically.
    let dir = tempfile::tempdir().unwrap();
    let temp_file = dir.path().join("upload.bin");
    let file_bytes = b"from-temp-file-payload";
    std::fs::write(&temp_file, file_bytes).unwrap();
    let file_blob_id = vec![0x83; jj_server_common::FILE_ID_LENGTH];
    blobs
        .put_blob_from_file(&file_blob_id, &temp_file, file_bytes.len() as u64)
        .await
        .unwrap();
    assert_eq!(
        blobs
            .get_blob_range(&file_blob_id, 0, None)
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        file_bytes
    );
    // An empty file. (Not one over Cloud Storage's 16 MiB resumable-upload threshold:
    // google-cloud-storage sends the emulator a `Host` without its port, and fake-gcs-server
    // builds the resumable upload's URL from it.)
    let empty_file = dir.path().join("empty.bin");
    std::fs::write(&empty_file, b"").unwrap();
    let empty_blob_id = vec![0x84; jj_server_common::FILE_ID_LENGTH];
    blobs
        .put_blob_from_file(&empty_blob_id, &empty_file, 0)
        .await
        .unwrap();
    let read = blobs
        .get_blob_range(&empty_blob_id, 0, None)
        .await
        .unwrap()
        .expect("empty blob must exist");
    assert!(read.is_empty(), "{read:?}");
}
#[tokio::test]
async fn composite_and_default_get_commits_with_generations_batch_filter_root_dedup_and_propagate_errors()
 {
    let spy = Arc::new(super::repos::NamespaceLookupCountingMeta::new());
    let store = CompositeStore::new(spy.clone(), Arc::new(MemoryBlobStore::new()));
    store
        .register_repo_in_project("repo-a", Some("proj-a"), None)
        .await
        .unwrap();
    store
        .register_repo_in_project("repo-b", Some("proj-b"), None)
        .await
        .unwrap();

    let empty_tree = jj_server_common::EMPTY_TREE_ID_BYTES.to_vec();
    let c1_id = vec![0x31; jj_server_common::COMMIT_ID_LENGTH];
    let c1 = Commit {
        commit_id: c1_id.clone(),
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![empty_tree.clone()],
        change_id: vec![0x41; jj_server_common::CHANGE_ID_LENGTH],
        description: "c1".to_string(),
        ..Default::default()
    };
    let c2_id = vec![0x32; jj_server_common::COMMIT_ID_LENGTH];
    let c2 = Commit {
        commit_id: c2_id.clone(),
        parent_commit_ids: vec![c1_id.clone()],
        root_tree_id: vec![empty_tree.clone()],
        change_id: vec![0x42; jj_server_common::CHANGE_ID_LENGTH],
        description: "c2".to_string(),
        ..Default::default()
    };
    let legacy_gen0_id = vec![0x33; jj_server_common::COMMIT_ID_LENGTH];
    let legacy_gen0 = Commit {
        commit_id: legacy_gen0_id.clone(),
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![empty_tree],
        change_id: vec![0x43; jj_server_common::CHANGE_ID_LENGTH],
        description: "legacy-gen-0".to_string(),
        ..Default::default()
    };
    store.put_commit("repo-a", &c1_id, &c1).await.unwrap();
    store.put_commit("repo-a", &c2_id, &c2).await.unwrap();
    spy.put_commit("proj-a", &legacy_gen0_id, &legacy_gen0, 0)
        .await
        .unwrap();

    // Unregistered namespaces fail closed even on empty or root-only inputs.
    assert!(matches!(
        store
            .get_commits_with_generations_batch("unknown-repo", &[])
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));
    assert!(matches!(
        store
            .get_commits_with_generations_batch(
                "unknown-repo",
                &[jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            )
            .await,
        Err(StoreError::RepoNotFound { .. })
    ));

    // Only root commit or empty slice short-circuits with zero backend reads.
    spy.commit_with_gen_reads.lock().unwrap().clear();
    assert!(
        store
            .get_commits_with_generations_batch(
                "repo-a",
                &[jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .get_commits_with_generations_batch("repo-a", &[])
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        spy.commit_with_gen_reads.lock().unwrap().is_empty(),
        "empty and root-only batches must not hit MetadataStore"
    );

    // Mixed batch strips root, deduplicates repeats, preserves legacy gen 0, and isolates projects.
    let missing_id = vec![0x99; jj_server_common::COMMIT_ID_LENGTH];
    let batch = store
        .get_commits_with_generations_batch(
            "repo-a",
            &[
                jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
                c1_id.clone(),
                c2_id.clone(),
                legacy_gen0_id.clone(),
                c1_id.clone(),
                missing_id.clone(),
            ],
        )
        .await
        .unwrap();
    assert_eq!(batch.len(), 3);
    assert_eq!(batch.get(&c1_id), Some(&(c1.clone(), 1)));
    assert_eq!(batch.get(&c2_id), Some(&(c2.clone(), 2)));
    assert_eq!(batch.get(&legacy_gen0_id), Some(&(legacy_gen0.clone(), 0)));
    let recorded_reads: Vec<Vec<u8>> = spy
        .commit_with_gen_reads
        .lock()
        .unwrap()
        .drain(..)
        .collect();
    assert_eq!(recorded_reads.len(), 4);
    assert!(
        !recorded_reads.contains(&jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()),
        "ROOT_COMMIT_ID_BYTES must be stripped before hitting MetadataStore"
    );
    let recorded_set: HashSet<Vec<u8>> = recorded_reads.into_iter().collect();
    assert_eq!(
        recorded_set,
        HashSet::from([
            c1_id.clone(),
            c2_id.clone(),
            legacy_gen0_id.clone(),
            missing_id.clone(),
        ])
    );

    // Project isolation: repo-b in proj-b sees none of proj-a's commits.
    assert!(
        store
            .get_commits_with_generations_batch("repo-b", &[c1_id.clone(), c2_id.clone()])
            .await
            .unwrap()
            .is_empty()
    );

    // Default MetadataStore::get_commits_with_generations_batch deduplicates direct callers
    // and propagates backend errors.
    spy.commit_with_gen_reads.lock().unwrap().clear();
    let direct = spy
        .get_commits_with_generations_batch(
            "proj-a",
            &[
                c1_id.clone(),
                c1_id.clone(),
                legacy_gen0_id.clone(),
                missing_id,
            ],
        )
        .await
        .unwrap();
    assert_eq!(direct.len(), 2);
    assert_eq!(direct.get(&c1_id), Some(&(c1, 1)));
    assert_eq!(direct.get(&legacy_gen0_id), Some(&(legacy_gen0, 0)));
    assert_eq!(spy.commit_with_gen_reads.lock().unwrap().len(), 3);

    *spy.fail_commit_with_gen_id.lock().unwrap() = Some(c2_id.clone());
    assert!(matches!(
        spy.get_commits_with_generations_batch("proj-a", &[c1_id, c2_id])
            .await,
        Err(StoreError::Unavailable(_))
    ));
}

#[tokio::test]
async fn composite_store_batch_writes_enforce_ordering_enrichment_and_validation() {
    use std::sync::Mutex;

    struct EventRecordingBlobStore {
        inner: MemoryBlobStore,
        meta: Arc<MemoryMetadataStore>,
        events: Arc<Mutex<Vec<(&'static str, Vec<u8>)>>>,
    }

    #[async_trait::async_trait]
    impl BlobStore for EventRecordingBlobStore {
        fn location_id(&self) -> &str {
            self.inner.location_id()
        }

        async fn put_blob(&self, blob_id: &[u8], data: Bytes) -> StoreResult<()> {
            assert!(
                self.meta
                    .get_blob_record("proj-comp", blob_id)
                    .await
                    .unwrap()
                    .is_none(),
                "BlobStore::put_blob must run before MetadataStore publishes the BlobRecord"
            );
            self.events
                .lock()
                .unwrap()
                .push(("put_blob", blob_id.to_vec()));
            self.inner.put_blob(blob_id, data).await
        }

        async fn notify_blob_published(&self, blob_id: &[u8], _data: Bytes) {
            assert!(
                self.meta
                    .get_blob_record("proj-comp", blob_id)
                    .await
                    .unwrap()
                    .is_some(),
                "notify_blob_published must run only after MetadataStore publishes the BlobRecord"
            );
            self.events
                .lock()
                .unwrap()
                .push(("notify", blob_id.to_vec()));
        }

        async fn get_blob(&self, blob_id: &[u8]) -> StoreResult<Option<Bytes>> {
            self.inner.get_blob(blob_id).await
        }

        async fn has_blob(&self, blob_id: &[u8]) -> StoreResult<bool> {
            self.inner.has_blob(blob_id).await
        }
    }

    let events = Arc::new(Mutex::new(Vec::new()));
    let meta = Arc::new(MemoryMetadataStore::new());
    let blobs = Arc::new(EventRecordingBlobStore {
        inner: MemoryBlobStore::new(),
        meta: Arc::clone(&meta),
        events: Arc::clone(&events),
    });
    let store = CompositeStore::with_config(
        meta.clone(),
        blobs,
        CompositeStoreConfig {
            inline_blob_threshold: 4,
            validate_dependencies: true,
            registered_projects_cache_capacity: 0,
        },
    );
    store.register_project("proj-comp", None).await.unwrap();

    // 1. put_files_batch: empty + inline (<= 4) + out-of-line (> 4) + duplicate.
    let empty_id = vec![0x01; 20];
    let inline_id = vec![0x02; 20];
    let ext_id = vec![0x03; 20];
    store
        .put_files_batch(
            "proj-comp",
            &[
                (empty_id.as_slice(), Bytes::new()),
                (inline_id.as_slice(), Bytes::from_static(b"tiny")),
                (ext_id.as_slice(), Bytes::from_static(b"out-of-line-bytes")),
                (ext_id.as_slice(), Bytes::from_static(b"out-of-line-bytes")),
            ],
        )
        .await
        .unwrap();
    let recorded = events.lock().unwrap().clone();
    assert_eq!(
        recorded,
        vec![("put_blob", ext_id.clone()), ("notify", ext_id.clone())],
        "only out-of-line deduplicated blobs should hit put_blob then notify_blob_published"
    );
    assert!(
        meta.get_blob_record("proj-comp", &empty_id)
            .await
            .unwrap()
            .unwrap()
            .inline_content
            .is_some()
    );
    assert!(
        meta.get_blob_record("proj-comp", &inline_id)
            .await
            .unwrap()
            .unwrap()
            .inline_content
            .is_some()
    );
    assert!(
        meta.get_blob_record("proj-comp", &ext_id)
            .await
            .unwrap()
            .unwrap()
            .inline_content
            .is_none()
    );

    // 1b. put_symlinks_batch rejects NUL targets upfront without persisting valid siblings.
    let valid_sym_id = vec![0x0a; 20];
    let bad_sym_id = vec![0x0b; 20];
    for ns in ["proj-comp", "unregistered-proj"] {
        assert!(matches!(
            store
                .put_symlinks_batch(
                    ns,
                    &[
                        (valid_sym_id.as_slice(), "../valid-target"),
                        (bad_sym_id.as_slice(), "bad\0target"),
                    ],
                )
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
    }
    assert!(matches!(
        store
            .put_symlinks_batch_in_project(
                "proj-comp",
                &[
                    (valid_sym_id.as_slice(), "../valid-target"),
                    (bad_sym_id.as_slice(), "bad\0target"),
                ],
            )
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    assert!(
        meta.get_symlink("proj-comp", &valid_sym_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        meta.get_symlink("proj-comp", &bad_sym_id)
            .await
            .unwrap()
            .is_none()
    );

    // 2. put_trees_batch with validate_dependencies = true rejects missing file/symlink/subtree
    //    dependencies, out-of-order subtrees, and non-empty EMPTY_TREE_ID without persisting any
    //    valid sibling tree in the failed batch.
    let leaf_id = vec![0x11; 20];
    let parent_id = vec![0x12; 20];
    let leaf_entries = vec![
        TreeEntry {
            name: "foo.rs".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::File(File {
                    id: ext_id.clone(),
                    executable: false,
                    copy_id: Vec::new(),
                    size_bytes: None,
                })),
            }),
            ..Default::default()
        },
        TreeEntry {
            name: "foo".to_string(),
            value: Some(TreeValue {
                value: Some(tree_value::Value::TreeId(
                    jj_server_common::EMPTY_TREE_ID_BYTES.to_vec(),
                )),
            }),
            ..Default::default()
        },
    ];
    let parent_entries = vec![TreeEntry {
        name: "sub".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::TreeId(leaf_id.clone())),
        }),
        ..Default::default()
    }];
    let sibling_tree_id = vec![0x13; 20];
    let bad_tree_id = vec![0x14; 20];
    let missing_file_entries = vec![TreeEntry {
        name: "missing.bin".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::File(File {
                id: vec![0x91; 20],
                executable: false,
                copy_id: Vec::new(),
                size_bytes: None,
            })),
        }),
        ..Default::default()
    }];
    let missing_sym_entries = vec![TreeEntry {
        name: "missing.link".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::SymlinkId(vec![0x92; 20])),
        }),
        ..Default::default()
    }];
    let missing_sub_entries = vec![TreeEntry {
        name: "missing_dir".to_string(),
        value: Some(TreeValue {
            value: Some(tree_value::Value::TreeId(vec![0x93; 20])),
        }),
        ..Default::default()
    }];

    // Non-empty EMPTY_TREE_ID_BYTES rejected upfront (both registered and unregistered namespace).
    for ns in ["proj-comp", "unregistered-proj"] {
        assert!(matches!(
            store
                .put_trees_batch(
                    ns,
                    &[
                        (sibling_tree_id.as_slice(), leaf_entries.as_slice()),
                        (
                            jj_server_common::EMPTY_TREE_ID_BYTES.as_slice(),
                            leaf_entries.as_slice(),
                        ),
                    ],
                )
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
    }
    assert!(matches!(
        store
            .put_trees_batch_in_project(
                "proj-comp",
                &[
                    (sibling_tree_id.as_slice(), leaf_entries.as_slice()),
                    (
                        jj_server_common::EMPTY_TREE_ID_BYTES.as_slice(),
                        leaf_entries.as_slice(),
                    ),
                ],
            )
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    assert!(
        meta.get_tree("proj-comp", &sibling_tree_id)
            .await
            .unwrap()
            .is_none()
    );

    // Missing file, missing symlink, missing external subtree, and out-of-order [parent, leaf]
    // with validate_dependencies = true all fail with exact MissingDependency kinds without
    // persisting any sibling tree in the batch.
    let err = store
        .put_trees_batch(
            "proj-comp",
            &[
                (sibling_tree_id.as_slice(), leaf_entries.as_slice()),
                (bad_tree_id.as_slice(), missing_file_entries.as_slice()),
            ],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            StoreError::MissingDependency {
                parent_kind: "tree",
                missing_kind: "file",
                ..
            }
        ),
        "expected missing file dependency, got {err:?}"
    );
    assert!(
        meta.get_tree("proj-comp", &sibling_tree_id)
            .await
            .unwrap()
            .is_none()
    );

    let err = store
        .put_trees_batch(
            "proj-comp",
            &[
                (sibling_tree_id.as_slice(), leaf_entries.as_slice()),
                (bad_tree_id.as_slice(), missing_sym_entries.as_slice()),
            ],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            StoreError::MissingDependency {
                parent_kind: "tree",
                missing_kind: "symlink",
                ..
            }
        ),
        "expected missing symlink dependency, got {err:?}"
    );
    assert!(
        meta.get_tree("proj-comp", &sibling_tree_id)
            .await
            .unwrap()
            .is_none()
    );

    let err = store
        .put_trees_batch(
            "proj-comp",
            &[
                (sibling_tree_id.as_slice(), leaf_entries.as_slice()),
                (bad_tree_id.as_slice(), missing_sub_entries.as_slice()),
            ],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            StoreError::MissingDependency {
                parent_kind: "tree",
                missing_kind: "subtree",
                ..
            }
        ),
        "expected missing subtree dependency, got {err:?}"
    );
    assert!(
        meta.get_tree("proj-comp", &sibling_tree_id)
            .await
            .unwrap()
            .is_none()
    );

    let err = store
        .put_trees_batch(
            "proj-comp",
            &[
                (sibling_tree_id.as_slice(), leaf_entries.as_slice()),
                (parent_id.as_slice(), parent_entries.as_slice()),
                (leaf_id.as_slice(), leaf_entries.as_slice()),
            ],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            StoreError::MissingDependency {
                parent_kind: "tree",
                missing_kind: "subtree",
                ..
            }
        ),
        "expected out-of-order subtree dependency, got {err:?}"
    );
    assert!(
        meta.get_tree("proj-comp", &sibling_tree_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        meta.get_tree("proj-comp", &leaf_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        meta.get_tree("proj-comp", &parent_id)
            .await
            .unwrap()
            .is_none()
    );

    // 2b. put_trees_batch with validate_dependencies = false STILL enriches File.size_bytes,
    //     sorts entries in UTF-8 order, and rejects out-of-order within-batch subtrees.
    let relaxed = CompositeStore::with_config(
        meta.clone(),
        Arc::new(MemoryBlobStore::new()),
        CompositeStoreConfig {
            inline_blob_threshold: 4,
            validate_dependencies: false,
            registered_projects_cache_capacity: 0,
        },
    );
    // Out-of-order [parent, leaf] rejected even when validate_dependencies = false.
    let err = relaxed
        .put_trees_batch(
            "proj-comp",
            &[
                (parent_id.as_slice(), parent_entries.as_slice()),
                (leaf_id.as_slice(), leaf_entries.as_slice()),
            ],
        )
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::InvalidArgument(_)));

    // Leaf-first succeeds, skips EMPTY_TREE_ID_BYTES, enriches File.size_bytes, sorts UTF-8.
    relaxed
        .put_trees_batch(
            "proj-comp",
            &[
                (jj_server_common::EMPTY_TREE_ID_BYTES.as_slice(), &[]),
                (leaf_id.as_slice(), leaf_entries.as_slice()),
                (parent_id.as_slice(), parent_entries.as_slice()),
            ],
        )
        .await
        .unwrap();
    let stored_leaf = relaxed.get_tree("proj-comp", &leaf_id).await.unwrap();
    assert_eq!(stored_leaf[0].name, "foo");
    assert_eq!(stored_leaf[1].name, "foo.rs");
    match stored_leaf[1]
        .value
        .as_ref()
        .unwrap()
        .value
        .as_ref()
        .unwrap()
    {
        tree_value::Value::File(f) => assert_eq!(f.size_bytes, Some(17)),
        other => panic!("expected File, got {other:?}"),
    }

    // 3. put_commits_batch: 500-commit chain computes monotonic generations 1..=500, and
    //    out-of-order within-batch parent references fail closed.
    let mut ids: Vec<Vec<u8>> = Vec::with_capacity(500);
    let mut commits = Vec::with_capacity(500);
    for i in 0u64..500 {
        let mut cid = vec![0x55; 20];
        cid[12..20].copy_from_slice(&i.to_be_bytes());
        let parent = if i == 0 {
            jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()
        } else {
            ids[(i - 1) as usize].clone()
        };
        let commit = Commit {
            commit_id: cid.clone(),
            change_id: vec![0x56; 16],
            parent_commit_ids: vec![parent],
            root_tree_id: vec![parent_id.clone()],
            description: format!("c-{i}"),
            ..Default::default()
        };
        ids.push(cid);
        commits.push(commit);
    }
    // Out-of-order [c1, c0] fails with MissingDependency when validate_dependencies = true.
    let err = store
        .put_commits_batch(
            "proj-comp",
            &[
                (ids[1].as_slice(), &commits[1]),
                (ids[0].as_slice(), &commits[0]),
            ],
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            StoreError::MissingDependency {
                parent_kind: "commit",
                missing_kind: "parent commit",
                ..
            }
        ),
        "expected missing parent commit dependency, got {err:?}"
    );
    // And with InvalidArgument when validate_dependencies = false.
    let err = relaxed
        .put_commits_batch(
            "proj-comp",
            &[
                (ids[1].as_slice(), &commits[1]),
                (ids[0].as_slice(), &commits[0]),
            ],
        )
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::InvalidArgument(_)));

    let batch_refs: Vec<(&[u8], &Commit)> = ids
        .iter()
        .zip(commits.iter())
        .map(|(cid, c)| (cid.as_slice(), c))
        .collect();
    store
        .put_commits_batch("proj-comp", &batch_refs)
        .await
        .unwrap();
    let gens = meta
        .get_commit_generations("proj-comp", &ids)
        .await
        .unwrap();
    for (i, cid) in ids.iter().enumerate() {
        assert_eq!(gens.get(cid.as_slice()).copied(), Some((i as u64) + 1));
    }

    // Unknown/overflowing parent generations (`0`, `u64::MAX`, `i64::MAX`, or missing with
    // `validate_dependencies = false`) normalize to `0` and propagate `0` to intra-batch
    // descendants, matching `CompositeStore::put_commit` 1:1.
    let max_parent = vec![0xfe; 20];
    meta.put_commit(
        "proj-comp",
        &max_parent,
        &Commit::default(),
        i64::MAX as u64,
    )
    .await
    .unwrap();
    let legacy_zero_parent = vec![0xfc; 20];
    meta.put_commit("proj-comp", &legacy_zero_parent, &Commit::default(), 0)
        .await
        .unwrap();
    let legacy_u64_max_parent = vec![0xfb; 20];
    meta.insert_commit_raw_generation_for_test(
        "proj-comp",
        &legacy_u64_max_parent,
        &Commit::default(),
        u64::MAX,
    );

    let make_gen_commit = |id_byte: u8, parents: Vec<Vec<u8>>| {
        let id = vec![id_byte; 20];
        let commit = Commit {
            commit_id: id.clone(),
            change_id: vec![id_byte; 16],
            parent_commit_ids: parents,
            root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
            ..Default::default()
        };
        (id, commit)
    };
    let (normal_sibling_id, normal_sibling) =
        make_gen_commit(0xfd, vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()]);
    let (overflow_child_id, overflow_child) = make_gen_commit(0xff, vec![max_parent]);
    let (overflow_grandchild_id, overflow_grandchild) =
        make_gen_commit(0xfa, vec![overflow_child_id.clone(), ids[0].clone()]);
    let (zero_child_id, zero_child) =
        make_gen_commit(0xf9, vec![legacy_zero_parent, ids[0].clone()]);
    let (zero_grandchild_id, zero_grandchild) = make_gen_commit(0xf8, vec![zero_child_id.clone()]);
    let (u64_max_child_id, u64_max_child) = make_gen_commit(0xf7, vec![legacy_u64_max_parent]);
    store
        .put_commits_batch(
            "proj-comp",
            &[
                (normal_sibling_id.as_slice(), &normal_sibling),
                (overflow_child_id.as_slice(), &overflow_child),
                (overflow_grandchild_id.as_slice(), &overflow_grandchild),
                (zero_child_id.as_slice(), &zero_child),
                (zero_grandchild_id.as_slice(), &zero_grandchild),
                (u64_max_child_id.as_slice(), &u64_max_child),
            ],
        )
        .await
        .unwrap();
    let norm_gens = meta
        .get_commit_generations(
            "proj-comp",
            &[
                normal_sibling_id.clone(),
                overflow_child_id.clone(),
                overflow_grandchild_id.clone(),
                zero_child_id.clone(),
                zero_grandchild_id.clone(),
                u64_max_child_id.clone(),
            ],
        )
        .await
        .unwrap();
    assert_eq!(norm_gens.get(&normal_sibling_id).copied(), Some(1));
    assert_eq!(norm_gens.get(&overflow_child_id).copied(), Some(0));
    assert_eq!(norm_gens.get(&overflow_grandchild_id).copied(), Some(0));
    assert_eq!(norm_gens.get(&zero_child_id).copied(), Some(0));
    assert_eq!(norm_gens.get(&zero_grandchild_id).copied(), Some(0));
    assert_eq!(norm_gens.get(&u64_max_child_id).copied(), Some(0));

    // Missing parent with validate_dependencies = false also normalizes to 0 and propagates
    // within the batch.
    let (missing_parent_child_id, missing_parent_child) =
        make_gen_commit(0xf6, vec![vec![0xee; 20]]);
    let (missing_parent_grandchild_id, missing_parent_grandchild) =
        make_gen_commit(0xf5, vec![missing_parent_child_id.clone()]);
    relaxed
        .put_commits_batch(
            "proj-comp",
            &[
                (missing_parent_child_id.as_slice(), &missing_parent_child),
                (
                    missing_parent_grandchild_id.as_slice(),
                    &missing_parent_grandchild,
                ),
            ],
        )
        .await
        .unwrap();
    let relaxed_gens = meta
        .get_commit_generations(
            "proj-comp",
            &[
                missing_parent_child_id.clone(),
                missing_parent_grandchild_id.clone(),
            ],
        )
        .await
        .unwrap();
    assert_eq!(relaxed_gens.get(&missing_parent_child_id).copied(), Some(0));
    assert_eq!(
        relaxed_gens.get(&missing_parent_grandchild_id).copied(),
        Some(0)
    );

    // Synthetic ROOT_COMMIT_ID_BYTES is rejected in both single-row and batch writes before
    // persisting any commit (and before namespace lookup).
    let root_commit = Commit {
        commit_id: jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec(),
        change_id: jj_server_common::ROOT_CHANGE_ID_BYTES.to_vec(),
        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        ..Default::default()
    };
    let sibling_id = vec![0x77; 20];
    let sibling_commit = Commit {
        commit_id: sibling_id.clone(),
        change_id: vec![0x78; 16],
        parent_commit_ids: vec![jj_server_common::ROOT_COMMIT_ID_BYTES.to_vec()],
        root_tree_id: vec![jj_server_common::EMPTY_TREE_ID_BYTES.to_vec()],
        ..Default::default()
    };
    for ns in ["proj-comp", "unregistered-proj"] {
        assert!(matches!(
            store
                .put_commit(ns, &jj_server_common::ROOT_COMMIT_ID_BYTES, &root_commit)
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            store
                .put_commits_batch(
                    ns,
                    &[
                        (sibling_id.as_slice(), &sibling_commit),
                        (
                            jj_server_common::ROOT_COMMIT_ID_BYTES.as_slice(),
                            &root_commit
                        ),
                    ],
                )
                .await,
            Err(StoreError::InvalidArgument(_))
        ));
    }
    assert!(matches!(
        store
            .put_commits_batch_in_project(
                "proj-comp",
                &[
                    (sibling_id.as_slice(), &sibling_commit),
                    (
                        jj_server_common::ROOT_COMMIT_ID_BYTES.as_slice(),
                        &root_commit,
                    ),
                ],
            )
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    assert!(
        !meta
            .has_commit("proj-comp", &jj_server_common::ROOT_COMMIT_ID_BYTES)
            .await
            .unwrap()
    );
    assert!(!meta.has_commit("proj-comp", &sibling_id).await.unwrap());
}
