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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use gix::objs::WriteTo as _;
use gix::prelude::Write as _;
use jj_lib::backend::CommitId;
use jj_lib::hex_util::encode_reverse_hex;
use jj_lib::object_id::ObjectId as _;
use jj_server_common::backend::{Commit, Signature, Timestamp};
use jj_server_common::op_store::op_store_service_server::OpStoreServiceServer;
use jj_server_common::op_store::{RefTarget, RefTargetTerm};
use jj_server_common::{
    CHANGE_ID_LENGTH, COMMIT_ID_LENGTH, EMPTY_TREE_ID_BYTES, ROOT_COMMIT_ID_BYTES,
};

use super::*;
use crate::util::{connect_backend_client, connect_op_store_client};

#[tokio::test]
async fn importer_and_exporter_reject_blank_repo_and_project_ids() {
    let dir = tempfile::tempdir().unwrap();
    for (repo_id, project_id) in [
        (Some("".to_string()), None),
        (Some("   ".to_string()), None),
        (Some("repo-1".to_string()), Some("".to_string())),
        (None, Some(" \t ".to_string())),
    ] {
        let err = GitImporter::new(GitImportOptions {
            git_dir: dir.path().to_path_buf(),
            server_url: "http://127.0.0.1:1".to_string(),
            project_id,
            repo_id,
            create_repo: true,
        })
        .run()
        .await
        .expect_err("blank repo_id/project_id must fail");
        assert!(
            err.to_string().contains("must not be empty or whitespace"),
            "unexpected error: {err}"
        );
    }

    for (repo_id, project_id) in [
        ("".to_string(), None),
        ("   ".to_string(), None),
        ("repo-1".to_string(), Some("".to_string())),
        ("repo-1".to_string(), Some("  ".to_string())),
    ] {
        let err = GitExporter::new(GitExportOptions {
            git_dir: dir.path().to_path_buf(),
            server_url: "http://127.0.0.1:1".to_string(),
            repo_id,
            project_id,
            bare: true,
            force: false,
        })
        .run()
        .await
        .expect_err("blank repo_id/project_id must fail");
        assert!(
            err.to_string().contains("must not be empty or whitespace"),
            "unexpected error: {err}"
        );
    }
}

#[test]
fn decode_change_id_header_uses_jj_reverse_hex() {
    let expected = vec![
        0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32,
        0x10,
    ];
    let rev = encode_reverse_hex(&expected);
    assert_eq!(
        decode_change_id_header(rev.as_bytes()),
        Some(expected.clone())
    );
    assert_eq!(
        decode_change_id_header(rev.to_ascii_uppercase().as_bytes()),
        Some(expected)
    );
    // Forward hex and wrong-length strings must not decode as jj change-ids.
    assert_eq!(
        decode_change_id_header(b"0123456789abcdeffedcba9876543210"),
        None
    );
    assert_eq!(decode_change_id_header(b"zzzz"), None);
}

#[tokio::test]
async fn git_importer_rejects_non_git_subdir_and_sha256_repo() {
    let dir = tempfile::tempdir().unwrap();

    // Subdirectory inside a valid Git repo must NOT silently discover and import the parent.
    let parent_repo = dir.path().join("parent");
    fs::create_dir_all(parent_repo.join("nested")).unwrap();
    let status = std::process::Command::new("git")
        .current_dir(&parent_repo)
        .args(["init", "-b", "main"])
        .status()
        .unwrap();
    assert!(status.success());

    let subdir_err = GitImporter::new(GitImportOptions {
        git_dir: parent_repo.join("nested"),
        server_url: "http://127.0.0.1:1".to_string(),
        project_id: None,
        repo_id: None,
        create_repo: true,
    })
    .run()
    .await
    .expect_err("non-git subdir inside a parent git repo must fail without upward discover");
    assert!(
        subdir_err
            .to_string()
            .contains("Failed to open Git repository"),
        "unexpected error: {subdir_err}"
    );

    // SHA-256 Git repository must be rejected upfront before contacting any server.
    let sha256_repo = dir.path().join("sha256");
    fs::create_dir_all(&sha256_repo).unwrap();
    let out = std::process::Command::new("git")
        .current_dir(&sha256_repo)
        .args(["init", "-b", "main", "--object-format=sha256"])
        .output()
        .unwrap();
    if out.status.success() {
        let err = GitImporter::new(GitImportOptions {
            git_dir: sha256_repo.clone(),
            server_url: "http://127.0.0.1:1".to_string(),
            project_id: None,
            repo_id: None,
            create_repo: true,
        })
        .run()
        .await
        .expect_err("SHA-256 Git repo must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("SHA-1") || msg.contains("Failed to open Git repository"),
            "unexpected error for SHA-256 repo: {msg}"
        );
        assert!(
            open_or_init_git_repo(&sha256_repo, false).is_err(),
            "exporting into an existing SHA-256 repo must fail"
        );
    }
}

#[tokio::test]
async fn publish_imported_refs_fails_without_publishing_when_op_or_view_read_fails() {
    for (fail_read_op, expected_msg) in [
        (true, "injected ReadOperation failure"),
        (false, "injected ReadView failure"),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let op_store = FailingReadOpStore {
            fail_read_op,
            ..Default::default()
        };
        let published = op_store.published.clone();
        let incoming = futures::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(OpStoreServiceServer::new(op_store))
                .serve_with_incoming(incoming),
        );

        let result = run_on_tokio(async move {
            let mut op_client = connect_op_store_client(url).await?;
            let heads = vec![vec![3; COMMIT_ID_LENGTH]];
            let no_ancestors = HashSet::new();
            let no_parents = HashMap::new();
            let no_branches = BTreeMap::new();
            publish_imported_refs(
                &mut op_client,
                None,
                "repo",
                &heads,
                &no_ancestors,
                &no_parents,
                &no_branches,
                &no_branches,
            )
            .await
        })
        .await;

        let err = result.expect_err("a failed read must abort the import");
        assert!(
            err.to_string().contains(expected_msg),
            "unexpected error: {err}"
        );
        assert!(
            !published.load(Ordering::SeqCst),
            "nothing may be published after a failed read"
        );
    }
}

#[test]
fn parse_jj_trees_header_enforces_strict_sha1_odd_tree_list() {
    let t1 = "1111111111111111111111111111111111111111";
    let t2 = "2222222222222222222222222222222222222222";
    let t3 = "3333333333333333333333333333333333333333";
    let t4 = "4444444444444444444444444444444444444444";
    let t5 = "5555555555555555555555555555555555555555";
    let sha256_1 = "1111111111111111111111111111111111111111111111111111111111111111";
    let sha256_2 = "2222222222222222222222222222222222222222222222222222222222222222";
    let sha256_3 = "3333333333333333333333333333333333333333333333333333333333333333";

    let make_commit_bytes = |extra_headers: Vec<(&str, &str)>| -> Vec<u8> {
        let mut buf = format!(
            "tree {t1}\n\
             author Test <test@example.com> 1730000000 +0000\n\
             committer Test <test@example.com> 1730000000 +0000\n"
        );
        for (k, v) in extra_headers {
            buf.push_str(&format!("{k} {v}\n"));
        }
        buf.push_str("\nmsg\n");
        buf.into_bytes()
    };

    // Absent header -> Ok(None).
    let no_hdr_bytes = make_commit_bytes(vec![]);
    let no_hdr = gix::objs::CommitRef::from_bytes(&no_hdr_bytes, gix::hash::Kind::Sha1).unwrap();
    assert_eq!(parse_jj_trees_header(&no_hdr).unwrap(), None);

    // Valid 3-tree SHA-1 header -> Ok(Some([t1, t2, t3])).
    let three_val = format!("{t1} {t2} {t3}");
    let valid3_bytes = make_commit_bytes(vec![("jj:trees", &three_val)]);
    let valid3 = gix::objs::CommitRef::from_bytes(&valid3_bytes, gix::hash::Kind::Sha1).unwrap();
    assert_eq!(
        parse_jj_trees_header(&valid3).unwrap(),
        Some(vec![
            gix::hash::ObjectId::from_hex(t1.as_bytes()).unwrap(),
            gix::hash::ObjectId::from_hex(t2.as_bytes()).unwrap(),
            gix::hash::ObjectId::from_hex(t3.as_bytes()).unwrap(),
        ])
    );

    // Valid 5-tree SHA-1 header -> Ok(Some([t1..t5])).
    let five_val = format!("{t1} {t2} {t3} {t4} {t5}");
    let valid5_bytes = make_commit_bytes(vec![("jj:trees", &five_val)]);
    let valid5 = gix::objs::CommitRef::from_bytes(&valid5_bytes, gix::hash::Kind::Sha1).unwrap();
    assert_eq!(parse_jj_trees_header(&valid5).unwrap().unwrap().len(), 5);

    // Only the first `jj:trees` header is parsed (ignoring any trailing duplicate).
    let dup_valid_first =
        make_commit_bytes(vec![("jj:trees", &three_val), ("jj:trees", "garbage")]);
    let dup_ref =
        gix::objs::CommitRef::from_bytes(&dup_valid_first, gix::hash::Kind::Sha1).unwrap();
    assert_eq!(parse_jj_trees_header(&dup_ref).unwrap().unwrap().len(), 3);

    // Invalid headers must all return an error.
    let cases = [
        ("empty", "".to_string()),
        ("malformed hex", format!("{t1} not-hex {t3}")),
        ("1-tree", t1.to_string()),
        ("2-tree (even)", format!("{t1} {t2}")),
        ("4-tree (even)", format!("{t1} {t2} {t3} {t4}")),
        (
            "SHA-256 64-char hex",
            format!("{sha256_1} {sha256_2} {sha256_3}"),
        ),
        ("tab separator", format!("{t1}\t{t2}\t{t3}")),
        ("double space", format!("{t1}  {t2} {t3}")),
        ("leading space", format!(" {t1} {t2} {t3}")),
        ("trailing space", format!("{t1} {t2} {t3} ")),
    ];
    for (label, value) in cases {
        let bytes = make_commit_bytes(vec![("jj:trees", &value)]);
        let commit_ref = gix::objs::CommitRef::from_bytes(&bytes, gix::hash::Kind::Sha1).unwrap();
        assert!(
            parse_jj_trees_header(&commit_ref).is_err(),
            "jj:trees case {label:?} ({value:?}) must be rejected"
        );
    }
}

#[tokio::test]
async fn collect_git_graph_rejects_cyclic_git_trees() {
    let dir = tempfile::tempdir().unwrap();

    let self_oid =
        gix::hash::ObjectId::from_hex(b"cccccccccccccccccccccccccccccccccccccccc").unwrap();
    let a_oid = gix::hash::ObjectId::from_hex(b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").unwrap();
    let b_oid = gix::hash::ObjectId::from_hex(b"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb").unwrap();

    let make_commit_pointing_at = |repo_dir: &Path, tree_oid: gix::hash::ObjectId| {
        let repo = gix::init_bare(repo_dir).unwrap();
        let commit_obj = gix::objs::Commit {
            tree: tree_oid,
            parents: Default::default(),
            author: gix::actor::Signature {
                name: "Test".into(),
                email: "test@example.com".into(),
                time: gix::date::Time::new(1_730_000_000, 0),
            },
            committer: gix::actor::Signature {
                name: "Test".into(),
                email: "test@example.com".into(),
                time: gix::date::Time::new(1_730_000_000, 0),
            },
            encoding: None,
            extra_headers: Vec::new(),
            message: "cyclic tree commit\n".into(),
        };
        let mut commit_buf = Vec::new();
        commit_obj.write_to(&mut commit_buf).unwrap();
        let commit_oid = repo
            .objects
            .write_buf(gix::objs::Kind::Commit, &commit_buf)
            .unwrap();
        write_test_git_refs(
            &repo,
            vec![(
                "refs/heads/main".try_into().unwrap(),
                gix::refs::Target::Object(commit_oid),
            )],
        )
        .unwrap();
        repo.into_sync()
    };

    // Self-cyclic tree `C -> C`.
    let self_dir = dir.path().join("self_cycle.git");
    let self_ts = make_commit_pointing_at(&self_dir, self_oid);
    write_crafted_loose_tree(&self_dir, self_oid, "loop", self_oid);
    let self_err = match collect_git_graph(&self_ts, &self_dir, &self_dir, false).await {
        Ok(_) => panic!("collect_git_graph must reject self-cyclic Git tree"),
        Err(err) => err,
    };
    assert!(
        self_err.to_string().contains("Cycle detected"),
        "unexpected error: {self_err}"
    );

    // Two-tree cycle `A -> B -> A`.
    let two_dir = dir.path().join("two_cycle.git");
    let two_ts = make_commit_pointing_at(&two_dir, a_oid);
    write_crafted_loose_tree(&two_dir, a_oid, "b", b_oid);
    write_crafted_loose_tree(&two_dir, b_oid, "a", a_oid);
    let two_err = match collect_git_graph(&two_ts, &two_dir, &two_dir, false).await {
        Ok(_) => panic!("collect_git_graph must reject A -> B -> A Git tree cycle"),
        Err(err) => err,
    };
    assert!(
        two_err.to_string().contains("Cycle detected"),
        "unexpected error: {two_err}"
    );
}

#[tokio::test]
async fn publish_imported_refs_merges_local_bookmarks_without_rewinding_or_erasing_conflicts() {
    let make_id = |b: u8| vec![b; COMMIT_ID_LENGTH];
    let base = make_id(0x10);
    let server_ahead = make_id(0x11);
    let git_ff = make_id(0x12);
    let server_div = make_id(0x13);
    let git_div = make_id(0x14);
    let conf_side_a = make_id(0x15);
    let conf_side_b = make_id(0x16);
    let conf_side_b_ff = make_id(0x17);
    let conf_side_c = make_id(0x18);
    let new_branch_tip = make_id(0x19);

    let make_commit = |id: &Vec<u8>, parents: Vec<Vec<u8>>| Commit {
        commit_id: id.clone(),
        change_id: vec![id[0]; CHANGE_ID_LENGTH],
        parent_commit_ids: parents,
        root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
        ..Default::default()
    };

    let commits = HashMap::from([
        (
            base.clone(),
            make_commit(&base, vec![ROOT_COMMIT_ID_BYTES.to_vec()]),
        ),
        (
            server_ahead.clone(),
            make_commit(&server_ahead, vec![base.clone()]),
        ),
        (git_ff.clone(), make_commit(&git_ff, vec![base.clone()])),
        (
            server_div.clone(),
            make_commit(&server_div, vec![base.clone()]),
        ),
        (git_div.clone(), make_commit(&git_div, vec![base.clone()])),
        (
            conf_side_a.clone(),
            make_commit(&conf_side_a, vec![base.clone()]),
        ),
        (
            conf_side_b.clone(),
            make_commit(&conf_side_b, vec![base.clone()]),
        ),
        (
            conf_side_b_ff.clone(),
            make_commit(&conf_side_b_ff, vec![conf_side_b.clone()]),
        ),
        (
            conf_side_c.clone(),
            make_commit(&conf_side_c, vec![base.clone()]),
        ),
        (
            new_branch_tip.clone(),
            make_commit(&new_branch_tip, vec![ROOT_COMMIT_ID_BYTES.to_vec()]),
        ),
    ]);

    let resolved = |id: &Vec<u8>| RefTarget {
        removes: Vec::new(),
        adds: vec![RefTargetTerm {
            commit_id: id.clone(),
        }],
    };

    let initial_view = jj_server_common::op_store::View {
        head_ids: vec![
            server_ahead.clone(),
            base.clone(),
            server_div.clone(),
            conf_side_a.clone(),
            conf_side_b.clone(),
        ],
        wc_commit_ids: HashMap::new(),
        local_bookmarks: HashMap::from([
            // JJ Server is ahead of Git (`base -> server_ahead`), Git imports `base`.
            ("server-ahead".to_string(), resolved(&server_ahead)),
            // Git fast-forwards ahead of JJ Server (`base -> git_ff`).
            ("git-ff".to_string(), resolved(&base)),
            // JJ Server (`server_div`) and Git (`git_div`) diverged from `base`.
            ("diverged".to_string(), resolved(&server_div)),
            // Pre-existing conflict where Git re-imports an ancestor (`base`).
            (
                "conflicted-behind".to_string(),
                RefTarget {
                    removes: vec![RefTargetTerm {
                        commit_id: base.clone(),
                    }],
                    adds: vec![
                        RefTargetTerm {
                            commit_id: conf_side_a.clone(),
                        },
                        RefTargetTerm {
                            commit_id: conf_side_b.clone(),
                        },
                    ],
                },
            ),
            // Pre-existing conflict where Git fast-forwards one side (`conf_side_b -> conf_side_b_ff`).
            (
                "conflicted-ff-side".to_string(),
                RefTarget {
                    removes: vec![RefTargetTerm {
                        commit_id: base.clone(),
                    }],
                    adds: vec![
                        RefTargetTerm {
                            commit_id: conf_side_a.clone(),
                        },
                        RefTargetTerm {
                            commit_id: conf_side_b.clone(),
                        },
                    ],
                },
            ),
            // Pre-existing conflict where Git imports an unrelated 3rd side (`conf_side_c`).
            (
                "conflicted-third-side".to_string(),
                RefTarget {
                    removes: Vec::new(),
                    adds: vec![
                        RefTargetTerm {
                            commit_id: conf_side_a.clone(),
                        },
                        RefTargetTerm {
                            commit_id: conf_side_b.clone(),
                        },
                    ],
                },
            ),
            // Pre-existing modify/delete conflict (`removes: [base], adds: [conf_side_b]`).
            (
                "conflicted-mod-del".to_string(),
                RefTarget {
                    removes: vec![RefTargetTerm {
                        commit_id: base.clone(),
                    }],
                    adds: vec![RefTargetTerm {
                        commit_id: conf_side_b.clone(),
                    }],
                },
            ),
        ]),
        remote_bookmarks: HashMap::new(),
    };

    let published_view = Arc::new(std::sync::Mutex::new(None));
    let op_store = MockOpStoreService {
        initial_view,
        published_view: Arc::clone(&published_view),
    };
    let backend = MockBackendService {
        commits,
        trees: HashMap::new(),
        files: HashMap::new(),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(OpStoreServiceServer::new(op_store))
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );

    let local_branches = BTreeMap::from([
        ("brand-new".to_string(), new_branch_tip.clone()),
        ("server-ahead".to_string(), base.clone()),
        ("git-ff".to_string(), git_ff.clone()),
        ("diverged".to_string(), git_div.clone()),
        ("conflicted-behind".to_string(), base.clone()),
        ("conflicted-ff-side".to_string(), conf_side_b_ff.clone()),
        ("conflicted-third-side".to_string(), conf_side_c.clone()),
        ("conflicted-mod-del".to_string(), conf_side_b_ff.clone()),
    ]);
    let heads = vec![
        git_ff.clone(),
        git_div.clone(),
        conf_side_b_ff.clone(),
        conf_side_c.clone(),
        new_branch_tip.clone(),
    ];
    let imported_ancestors = HashSet::from([base.clone(), conf_side_b.clone()]);
    let imported_parents = HashMap::from([
        (base.clone(), vec![ROOT_COMMIT_ID_BYTES.to_vec()]),
        (git_ff.clone(), vec![base.clone()]),
        (git_div.clone(), vec![base.clone()]),
        (conf_side_b.clone(), vec![base.clone()]),
        (conf_side_b_ff.clone(), vec![conf_side_b.clone()]),
        (conf_side_c.clone(), vec![base.clone()]),
        (new_branch_tip.clone(), vec![ROOT_COMMIT_ID_BYTES.to_vec()]),
    ]);

    let mut op_client = connect_op_store_client(url.clone()).await.unwrap();
    let mut backend_client = connect_backend_client(url).await.unwrap();
    let no_remotes = BTreeMap::new();
    let count = publish_imported_refs(
        &mut op_client,
        Some((&mut backend_client, "proj")),
        "repo",
        &heads,
        &imported_ancestors,
        &imported_parents,
        &local_branches,
        &no_remotes,
    )
    .await
    .expect("publish_imported_refs must succeed");
    assert_eq!(count, local_branches.len());

    let view = published_view
        .lock()
        .unwrap()
        .clone()
        .expect("view must be published");

    let jj_view = crate::op_store::view_from_proto(view.clone())
        .expect("published view must be valid jj_lib::op_store::View");

    // New bookmark inserted.
    assert_eq!(view.local_bookmarks["brand-new"], resolved(&new_branch_tip));

    // JJ Server ahead of Git: must NOT rewind.
    assert_eq!(
        view.local_bookmarks["server-ahead"],
        resolved(&server_ahead)
    );

    // Git fast-forwarded ahead of JJ Server: must fast-forward.
    assert_eq!(view.local_bookmarks["git-ff"], resolved(&git_ff));

    // Diverged: must record conflicted RefTarget preserving both sides.
    let diverged = &view.local_bookmarks["diverged"];
    assert!(diverged.removes.is_empty());
    assert_eq!(
        diverged
            .adds
            .iter()
            .map(|t| t.commit_id.clone())
            .collect::<Vec<_>>(),
        vec![server_div.clone(), git_div.clone()]
    );
    let jj_div = &jj_view.local_bookmarks[jj_lib::ref_name::RefName::new("diverged")];
    assert!(!jj_div.is_resolved());
    assert_eq!(
        jj_div
            .present_adds()
            .map(|id| id.as_bytes().to_vec())
            .collect::<Vec<_>>(),
        vec![server_div, git_div]
    );

    // Already conflicted with Git behind: conflict preserved verbatim.
    let conf_behind = &view.local_bookmarks["conflicted-behind"];
    assert_eq!(conf_behind.removes.len(), 1);
    assert_eq!(conf_behind.removes[0].commit_id, base);
    assert_eq!(
        conf_behind
            .adds
            .iter()
            .map(|t| t.commit_id.clone())
            .collect::<Vec<_>>(),
        vec![conf_side_a.clone(), conf_side_b.clone()]
    );

    // Already conflicted with Git fast-forwarding one side: stays conflicted and
    // advances only the Git side.
    let conf_ff = &view.local_bookmarks["conflicted-ff-side"];
    assert_eq!(conf_ff.removes.len(), 1);
    assert_eq!(conf_ff.removes[0].commit_id, base);
    assert_eq!(
        conf_ff
            .adds
            .iter()
            .map(|t| t.commit_id.clone())
            .collect::<Vec<_>>(),
        vec![conf_side_a.clone(), conf_side_b_ff.clone()]
    );

    // Already conflicted with unrelated 3rd Git commit: preserves conflict + adds 3rd side.
    let conf_third = &view.local_bookmarks["conflicted-third-side"];
    assert!(conf_third.removes.is_empty());
    assert_eq!(
        conf_third
            .adds
            .iter()
            .map(|t| t.commit_id.clone())
            .collect::<Vec<_>>(),
        vec![conf_side_a, conf_side_b, conf_side_c]
    );

    // Pre-existing modify/delete conflict: stays conflicted (removes retained).
    let conf_mod_del = &view.local_bookmarks["conflicted-mod-del"];
    assert_eq!(conf_mod_del.removes.len(), 1);
    assert_eq!(conf_mod_del.removes[0].commit_id, base);
    assert_eq!(
        conf_mod_del
            .adds
            .iter()
            .map(|t| t.commit_id.clone())
            .collect::<Vec<_>>(),
        vec![conf_side_b_ff]
    );
    assert!(
        !jj_view.local_bookmarks[jj_lib::ref_name::RefName::new("conflicted-mod-del")]
            .is_resolved()
    );
}

#[tokio::test]
async fn merge_imported_local_bookmark_preserves_arity_without_phantom_deletions() {
    let make_id = |b: u8| vec![b; COMMIT_ID_LENGTH];
    let base = make_id(0x20);
    let side_a = make_id(0x21);
    let side_b = make_id(0x22);
    let merge_ab = make_id(0x23);

    let r1 = make_id(0x30);
    let r2 = make_id(0x31);
    let a1 = make_id(0x32);
    let a2 = make_id(0x33);
    let a2_ff = make_id(0x34);
    let a3 = make_id(0x35);
    let merge_a1_a2 = make_id(0x36);

    let parents = HashMap::from([
        (base.clone(), vec![ROOT_COMMIT_ID_BYTES.to_vec()]),
        (side_a.clone(), vec![base.clone()]),
        (side_b.clone(), vec![base.clone()]),
        (merge_ab.clone(), vec![side_a.clone(), side_b.clone()]),
        (r1.clone(), vec![ROOT_COMMIT_ID_BYTES.to_vec()]),
        (r2.clone(), vec![ROOT_COMMIT_ID_BYTES.to_vec()]),
        (a1.clone(), vec![r1.clone()]),
        (a2.clone(), vec![r1.clone(), r2.clone()]),
        (a2_ff.clone(), vec![a2.clone()]),
        (a3.clone(), vec![r2.clone()]),
        (merge_a1_a2.clone(), vec![a1.clone(), a2.clone()]),
    ]);
    let mut cache = CommitParentCache::new(&parents);
    let mut no_client = None;

    let decode_legacy = |target: &RefTarget| {
        jj_lib::op_store::RefTarget::from_legacy_form(
            target
                .removes
                .iter()
                .map(|t| CommitId::from_bytes(&t.commit_id)),
            target
                .adds
                .iter()
                .map(|t| CommitId::from_bytes(&t.commit_id)),
        )
    };

    // 2-way conflict `removes: [base], adds: [side_a, side_b]` + merge commit `merge_ab`
    // superseding both `side_a` and `side_b`: must NOT shrink `adds` to len 1 (which would
    // decode as `[Some(merge_ab), Some(base), None]` and fabricate a bookmark deletion).
    let two_way = RefTarget {
        removes: vec![RefTargetTerm {
            commit_id: base.clone(),
        }],
        adds: vec![
            RefTargetTerm {
                commit_id: side_a.clone(),
            },
            RefTargetTerm {
                commit_id: side_b.clone(),
            },
        ],
    };
    let merged_two_way =
        merge_imported_local_bookmark(Some(&two_way), &merge_ab, &mut cache, &mut no_client)
            .await
            .unwrap();
    assert_eq!(merged_two_way.removes, two_way.removes);
    assert_eq!(
        merged_two_way
            .adds
            .iter()
            .map(|t| t.commit_id.clone())
            .collect::<Vec<_>>(),
        vec![side_a.clone(), side_b.clone(), merge_ab.clone()]
    );
    let jj_two_way = decode_legacy(&merged_two_way);
    assert!(!jj_two_way.is_resolved());
    assert!(
        jj_two_way.adds().all(Option::is_some),
        "2-way conflict merge must never fabricate a phantom None add term: {jj_two_way:?}"
    );
    assert_eq!(
        jj_two_way
            .present_adds()
            .map(|id| id.as_bytes().to_vec())
            .collect::<Vec<_>>(),
        vec![side_a, side_b, merge_ab.clone()]
    );
    // Re-importing the same merge commit again is idempotent.
    let merged_two_way_again =
        merge_imported_local_bookmark(Some(&merged_two_way), &merge_ab, &mut cache, &mut no_client)
            .await
            .unwrap();
    assert_eq!(merged_two_way_again, merged_two_way);

    // 3-way conflict `removes: [r1, r2], adds: [a1, a2, a3]` + merge commit `merge_a1_a2`
    // superseding `a1` and `a2` (but NOT `a3`): must NOT shrink `adds` below
    // `removes.len() + 1`.
    let three_way = RefTarget {
        removes: vec![
            RefTargetTerm {
                commit_id: r1.clone(),
            },
            RefTargetTerm {
                commit_id: r2.clone(),
            },
        ],
        adds: vec![
            RefTargetTerm {
                commit_id: a1.clone(),
            },
            RefTargetTerm {
                commit_id: a2.clone(),
            },
            RefTargetTerm {
                commit_id: a3.clone(),
            },
        ],
    };
    let merged_three_way =
        merge_imported_local_bookmark(Some(&three_way), &merge_a1_a2, &mut cache, &mut no_client)
            .await
            .unwrap();
    assert_eq!(merged_three_way.removes, three_way.removes);
    assert_eq!(
        merged_three_way
            .adds
            .iter()
            .map(|t| t.commit_id.clone())
            .collect::<Vec<_>>(),
        vec![a1.clone(), a2.clone(), a3.clone(), merge_a1_a2.clone()]
    );
    let jj_three_way = decode_legacy(&merged_three_way);
    assert!(!jj_three_way.is_resolved());
    assert!(
        jj_three_way.adds().all(Option::is_some),
        "3-way conflict merge must never fabricate a phantom None add term: {jj_three_way:?}"
    );
    assert_eq!(
        jj_three_way
            .present_adds()
            .map(|id| id.as_bytes().to_vec())
            .collect::<Vec<_>>(),
        vec![a1.clone(), a2, a3.clone(), merge_a1_a2]
    );

    // 3-way conflict + single-side fast-forward `a2_ff`: strictly one superseded side is
    // substituted in place, preserving exact `adds.len() == removes.len() + 1` arity.
    let merged_three_way_ff =
        merge_imported_local_bookmark(Some(&three_way), &a2_ff, &mut cache, &mut no_client)
            .await
            .unwrap();
    assert_eq!(merged_three_way_ff.removes, three_way.removes);
    assert_eq!(
        merged_three_way_ff
            .adds
            .iter()
            .map(|t| t.commit_id.clone())
            .collect::<Vec<_>>(),
        vec![a1.clone(), a2_ff.clone(), a3.clone()]
    );
    let jj_three_way_ff = decode_legacy(&merged_three_way_ff);
    assert!(!jj_three_way_ff.is_resolved());
    assert!(jj_three_way_ff.adds().all(Option::is_some));
    assert!(jj_three_way_ff.removes().all(Option::is_some));
}

#[tokio::test]
async fn merge_imported_local_bookmark_does_not_self_cancel_removed_conflict_base() {
    let make_id = |b: u8| vec![b; COMMIT_ID_LENGTH];
    // Commit B is an ancestor of A (`B < A`), and C is an unrelated branch off root.
    let commit_b = make_id(0x40);
    let commit_a = make_id(0x41);
    let commit_c = make_id(0x42);

    let parents = HashMap::from([
        (commit_b.clone(), vec![ROOT_COMMIT_ID_BYTES.to_vec()]),
        (commit_a.clone(), vec![commit_b.clone()]),
        (commit_c.clone(), vec![ROOT_COMMIT_ID_BYTES.to_vec()]),
    ]);
    let mut cache = CommitParentCache::new(&parents);
    let mut no_client = None;

    let decode_simplified = |target: &RefTarget| {
        jj_lib::op_store::RefTarget::from_legacy_form(
            target
                .removes
                .iter()
                .map(|t| CommitId::from_bytes(&t.commit_id)),
            target
                .adds
                .iter()
                .map(|t| CommitId::from_bytes(&t.commit_id)),
        )
        .simplify()
    };

    // Case (a): `removes: [A], adds: [B]` (`B < A`) + `imported_id = A`.
    // Substituting B -> A would yield `removes: [A], adds: [A]`, which simplifies to absent.
    let mod_del = RefTarget {
        removes: vec![RefTargetTerm {
            commit_id: commit_a.clone(),
        }],
        adds: vec![RefTargetTerm {
            commit_id: commit_b.clone(),
        }],
    };
    let merged_mod_del =
        merge_imported_local_bookmark(Some(&mod_del), &commit_a, &mut cache, &mut no_client)
            .await
            .unwrap();
    assert_eq!(merged_mod_del, mod_del);
    let jj_mod_del = decode_simplified(&merged_mod_del);
    assert!(!jj_mod_del.is_absent());
    assert!(!jj_mod_del.is_resolved());

    // Case (b): `removes: [A], adds: [B, C]` (`B < A`) + `imported_id = A`.
    // Substituting B -> A would yield `removes: [A], adds: [A, C]`, whose `.simplify()`
    // cancels `+A` with `-A` and silently collapses the conflict to resolved `C`.
    let two_side = RefTarget {
        removes: vec![RefTargetTerm {
            commit_id: commit_a.clone(),
        }],
        adds: vec![
            RefTargetTerm {
                commit_id: commit_b.clone(),
            },
            RefTargetTerm {
                commit_id: commit_c.clone(),
            },
        ],
    };
    let merged_two_side =
        merge_imported_local_bookmark(Some(&two_side), &commit_a, &mut cache, &mut no_client)
            .await
            .unwrap();
    assert_eq!(merged_two_side, two_side);
    let jj_two_side = decode_simplified(&merged_two_side);
    assert!(!jj_two_side.is_absent());
    assert!(!jj_two_side.is_resolved());
    assert_eq!(
        jj_two_side
            .present_adds()
            .map(|id| id.as_bytes().to_vec())
            .collect::<Vec<_>>(),
        vec![commit_b, commit_c]
    );

    // Case (c): `removes: [A], adds: []` + `imported_id = A`.
    // Appending A would yield `removes: [A], adds: [A]`, which simplifies to absent.
    let remove_only = RefTarget {
        removes: vec![RefTargetTerm {
            commit_id: commit_a.clone(),
        }],
        adds: Vec::new(),
    };
    let merged_remove_only =
        merge_imported_local_bookmark(Some(&remove_only), &commit_a, &mut cache, &mut no_client)
            .await
            .unwrap();
    assert_eq!(merged_remove_only, remove_only);
    let jj_remove_only = decode_simplified(&merged_remove_only);
    assert!(!jj_remove_only.is_absent());
    assert!(!jj_remove_only.is_resolved());
}

#[tokio::test]
async fn commit_graph_dfs_rejects_cycles_and_allows_diamonds_both_directions() {
    let dir = tempfile::tempdir().unwrap();
    let empty_tree_oid = gix::hash::ObjectId::try_from(EMPTY_TREE_ID_BYTES.as_slice()).unwrap();

    // Import direction (`collect_git_graph`).
    // Self-cycle `A -> A`.
    let self_dir = dir.path().join("import_self_cycle.git");
    let self_repo = gix::init_bare(&self_dir).unwrap();
    let self_oid =
        gix::hash::ObjectId::from_hex(b"1111111111111111111111111111111111111111").unwrap();
    write_crafted_loose_commit(&self_dir, self_oid, empty_tree_oid, &[self_oid]);
    write_test_git_refs(
        &self_repo,
        vec![(
            "refs/heads/main".try_into().unwrap(),
            gix::refs::Target::Object(self_oid),
        )],
    )
    .unwrap();
    let err = match collect_git_graph(&self_repo.into_sync(), &self_dir, &self_dir, false).await {
        Ok(_) => panic!("self-cyclic Git commit must fail collect_git_graph"),
        Err(err) => err,
    };
    assert!(
        err.to_string()
            .contains("Cycle detected in Git commit graph"),
        "unexpected error: {err}"
    );

    // Two-commit cycle `A -> B -> A`.
    let two_dir = dir.path().join("import_two_cycle.git");
    let two_repo = gix::init_bare(&two_dir).unwrap();
    let a_oid = gix::hash::ObjectId::from_hex(b"2222222222222222222222222222222222222222").unwrap();
    let b_oid = gix::hash::ObjectId::from_hex(b"3333333333333333333333333333333333333333").unwrap();
    write_crafted_loose_commit(&two_dir, a_oid, empty_tree_oid, &[b_oid]);
    write_crafted_loose_commit(&two_dir, b_oid, empty_tree_oid, &[a_oid]);
    write_test_git_refs(
        &two_repo,
        vec![(
            "refs/heads/main".try_into().unwrap(),
            gix::refs::Target::Object(a_oid),
        )],
    )
    .unwrap();
    let err = match collect_git_graph(&two_repo.into_sync(), &two_dir, &two_dir, false).await {
        Ok(_) => panic!("2-cycle Git commits must fail collect_git_graph"),
        Err(err) => err,
    };
    assert!(
        err.to_string()
            .contains("Cycle detected in Git commit graph"),
        "unexpected error: {err}"
    );

    // Valid diamond DAG `D -> [B, A], B -> [A]` (same ancestor queued twice) succeeds.
    let diamond_dir = dir.path().join("import_diamond.git");
    let diamond_repo = gix::init_bare(&diamond_dir).unwrap();
    let empty_tree = diamond_repo
        .objects
        .write_buf(gix::objs::Kind::Tree, &[])
        .unwrap();
    let write_commit = |parents: Vec<gix::hash::ObjectId>, msg: &str| {
        let c = gix::objs::Commit {
            tree: empty_tree,
            parents: parents.into(),
            author: gix::actor::Signature {
                name: "Test".into(),
                email: "test@example.com".into(),
                time: gix::date::Time::new(1_730_000_000, 0),
            },
            committer: gix::actor::Signature {
                name: "Test".into(),
                email: "test@example.com".into(),
                time: gix::date::Time::new(1_730_000_000, 0),
            },
            encoding: None,
            extra_headers: Vec::new(),
            message: msg.into(),
        };
        let mut buf = Vec::new();
        c.write_to(&mut buf).unwrap();
        diamond_repo
            .objects
            .write_buf(gix::objs::Kind::Commit, &buf)
            .unwrap()
    };
    let ca = write_commit(vec![], "A\n");
    let cb = write_commit(vec![ca], "B\n");
    let cd = write_commit(vec![cb, ca], "D\n");
    write_test_git_refs(
        &diamond_repo,
        vec![(
            "refs/heads/main".try_into().unwrap(),
            gix::refs::Target::Object(cd),
        )],
    )
    .unwrap();
    let collected = collect_git_graph(&diamond_repo.into_sync(), &diamond_dir, &diamond_dir, false)
        .await
        .expect("diamond commit DAG must not trigger false cycle");
    assert_eq!(collected.topo_commits, vec![ca, cb, cd]);

    // Export direction (`GitExporter::run`).
    let make_export_commit = |id: &[u8], parents: Vec<Vec<u8>>, msg: &str| Commit {
        commit_id: id.to_vec(),
        change_id: vec![0x71; CHANGE_ID_LENGTH],
        parent_commit_ids: parents,
        root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
        description: msg.to_string(),
        author: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        committer: Some(Signature {
            name: "Test".to_string(),
            email: "test@example.com".to_string(),
            timestamp: Some(Timestamp {
                millis_since_epoch: 1_730_000_000_000,
                tz_offset: 0,
            }),
        }),
        ..Default::default()
    };

    let cyc_a = vec![0xaa; COMMIT_ID_LENGTH];
    let cyc_b = vec![0xbb; COMMIT_ID_LENGTH];
    for (label, head, commits) in [
        (
            "export self-cycle",
            cyc_a.clone(),
            HashMap::from([(
                cyc_a.clone(),
                make_export_commit(&cyc_a, vec![cyc_a.clone()], "self\n"),
            )]),
        ),
        (
            "export two-cycle",
            cyc_a.clone(),
            HashMap::from([
                (
                    cyc_a.clone(),
                    make_export_commit(&cyc_a, vec![cyc_b.clone()], "a\n"),
                ),
                (
                    cyc_b.clone(),
                    make_export_commit(&cyc_b, vec![cyc_a.clone()], "b\n"),
                ),
            ]),
        ),
    ] {
        let op_store = MockOpStoreService {
            initial_view: jj_server_common::op_store::View {
                head_ids: vec![head.clone()],
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::from([(
                    "main".to_string(),
                    RefTarget {
                        removes: Vec::new(),
                        adds: vec![RefTargetTerm { commit_id: head }],
                    },
                )]),
                remote_bookmarks: HashMap::new(),
            },
            published_view: Arc::new(std::sync::Mutex::new(None)),
        };
        let backend = MockBackendService {
            commits,
            trees: HashMap::new(),
            files: HashMap::new(),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let incoming = futures::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(OpStoreServiceServer::new(op_store))
                .add_service(
                    jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                        backend,
                    ),
                )
                .serve_with_incoming(incoming),
        );
        let dst = dir.path().join(label.replace(' ', "_"));
        let err = GitExporter::new(GitExportOptions {
            git_dir: dst.clone(),
            server_url: url,
            repo_id: "repo".to_string(),
            project_id: None,
            bare: true,
            force: false,
        })
        .run()
        .await
        .expect_err("cyclic commit graph must fail export");
        assert!(
            err.to_string()
                .contains("Cycle detected in JJ Server commit graph"),
            "{label}: unexpected error: {err}"
        );
        assert!(!dst.exists());
    }

    // Valid export diamond DAG `D -> [B, A], B -> [A]`.
    let mut exp_a = make_export_commit(&[], vec![ROOT_COMMIT_ID_BYTES.to_vec()], "A\n");
    let exp_a_id = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Commit,
        &serialize_proto_commit_to_git(&exp_a, true).unwrap(),
    )
    .unwrap()
    .as_bytes()
    .to_vec();
    exp_a.commit_id = exp_a_id.clone();

    let mut exp_b = make_export_commit(&[], vec![exp_a_id.clone()], "B\n");
    let exp_b_id = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Commit,
        &serialize_proto_commit_to_git(&exp_b, true).unwrap(),
    )
    .unwrap()
    .as_bytes()
    .to_vec();
    exp_b.commit_id = exp_b_id.clone();

    let mut exp_d = make_export_commit(&[], vec![exp_b_id.clone(), exp_a_id.clone()], "D\n");
    let exp_d_id = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Commit,
        &serialize_proto_commit_to_git(&exp_d, true).unwrap(),
    )
    .unwrap()
    .as_bytes()
    .to_vec();
    exp_d.commit_id = exp_d_id.clone();

    let op_store = MockOpStoreService {
        initial_view: jj_server_common::op_store::View {
            head_ids: vec![exp_d_id.clone()],
            wc_commit_ids: HashMap::new(),
            local_bookmarks: HashMap::from([(
                "main".to_string(),
                RefTarget {
                    removes: Vec::new(),
                    adds: vec![RefTargetTerm {
                        commit_id: exp_d_id.clone(),
                    }],
                },
            )]),
            remote_bookmarks: HashMap::new(),
        },
        published_view: Arc::new(std::sync::Mutex::new(None)),
    };
    let backend = MockBackendService {
        commits: HashMap::from([(exp_a_id, exp_a), (exp_b_id, exp_b), (exp_d_id, exp_d)]),
        trees: HashMap::new(),
        files: HashMap::new(),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(OpStoreServiceServer::new(op_store))
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );
    let diamond_dst = dir.path().join("export_diamond.git");
    let report = GitExporter::new(GitExportOptions {
        git_dir: diamond_dst,
        server_url: url,
        repo_id: "repo".to_string(),
        project_id: None,
        bare: true,
        force: false,
    })
    .run()
    .await
    .expect("diamond commit DAG must export without false cycle");
    assert_eq!(report.commits_exported, 3);
}

#[tokio::test]
async fn collect_git_graph_preflight_validates_commit_metadata_object_kinds_symlinks_and_trees() {
    let dir = tempfile::tempdir().unwrap();

    let make_bare_with_commit_bytes = |name: &str, commit_bytes: &[u8]| {
        let path = dir.path().join(name);
        let repo = gix::init_bare(&path).unwrap();
        let oid = repo
            .objects
            .write_buf(gix::objs::Kind::Commit, commit_bytes)
            .unwrap();
        write_test_git_refs(
            &repo,
            vec![(
                "refs/heads/main".try_into().unwrap(),
                gix::refs::Target::Object(oid),
            )],
        )
        .unwrap();
        (path, repo.into_sync(), oid)
    };

    let empty_tree_hex = hex::encode(EMPTY_TREE_ID_BYTES);

    // Missing author timestamp fails in `collect_git_graph` preflight with commit OID and
    // "Invalid Git author".
    let bad_author_bytes = format!(
        "tree {empty_tree_hex}\nauthor A U Thor <a@example.com>\ncommitter A U Thor <a@example.com> 1730000000 +0000\n\nmsg\n"
    );
    let (p1, ts1, bad_author_oid) =
        make_bare_with_commit_bytes("bad_author.git", bad_author_bytes.as_bytes());
    let err = match collect_git_graph(&ts1, &p1, &p1, false).await {
        Ok(_) => panic!("missing author timestamp must fail preflight"),
        Err(err) => err,
    };
    let msg = err.to_string();
    assert!(msg.contains(&bad_author_oid.to_string()), "got: {msg}");
    assert!(
        msg.to_ascii_lowercase().contains("invalid git author"),
        "got: {msg}"
    );

    // Malformed `jj:conflict-labels` headers (without `jj:trees`, wrong count, non-UTF-8,
    // all-empty) fail in `collect_git_graph` preflight.
    let t1 = hex::encode(EMPTY_TREE_ID_BYTES);
    let label_cases: Vec<(&str, Vec<u8>)> = vec![
        (
            "labels without jj:trees",
            format!(
                "tree {t1}\nauthor T <t@e> 1730000000 +0000\ncommitter T <t@e> 1730000000 +0000\njj:conflict-labels a\n\nmsg\n"
            )
            .into_bytes(),
        ),
        (
            "wrong label count",
            format!(
                "tree {t1}\nauthor T <t@e> 1730000000 +0000\ncommitter T <t@e> 1730000000 +0000\njj:trees {t1} {t1} {t1}\njj:conflict-labels a\n b\n\nmsg\n"
            )
            .into_bytes(),
        ),
        (
            "non-utf8 conflict labels",
            [
                format!(
                    "tree {t1}\nauthor T <t@e> 1730000000 +0000\ncommitter T <t@e> 1730000000 +0000\njj:trees {t1} {t1} {t1}\njj:conflict-labels "
                )
                .as_bytes(),
                b"\xff\n b\n c\n\nmsg\n",
            ]
            .concat(),
        ),
        (
            "all-empty conflict labels",
            format!(
                "tree {t1}\nauthor T <t@e> 1730000000 +0000\ncommitter T <t@e> 1730000000 +0000\njj:trees {t1} {t1} {t1}\njj:conflict-labels \n \n \n\nmsg\n"
            )
            .into_bytes(),
        ),
    ];
    for (idx, (label, bytes)) in label_cases.into_iter().enumerate() {
        let (p, ts, _) = make_bare_with_commit_bytes(&format!("bad_labels_{idx}.git"), &bytes);
        let err = match collect_git_graph(&ts, &p, &p, false).await {
            Ok(_) => panic!("{label} must fail preflight"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("jj:conflict-labels"),
            "{label}: unexpected error: {err}"
        );
    }

    // Commit pointing `tree` at a Blob object fails object-kind preflight.
    let wrong_tree_kind_dir = dir.path().join("wrong_tree_kind.git");
    let r3 = gix::init_bare(&wrong_tree_kind_dir).unwrap();
    let blob_oid = r3
        .objects
        .write_buf(gix::objs::Kind::Blob, b"not a tree\n")
        .unwrap();
    let c_wrong_tree = format!(
        "tree {blob_oid}\nauthor T <t@e> 1730000000 +0000\ncommitter T <t@e> 1730000000 +0000\n\nmsg\n"
    );
    let c3_oid = r3
        .objects
        .write_buf(gix::objs::Kind::Commit, c_wrong_tree.as_bytes())
        .unwrap();
    write_test_git_refs(
        &r3,
        vec![(
            "refs/heads/main".try_into().unwrap(),
            gix::refs::Target::Object(c3_oid),
        )],
    )
    .unwrap();
    let err = match collect_git_graph(
        &r3.into_sync(),
        &wrong_tree_kind_dir,
        &wrong_tree_kind_dir,
        false,
    )
    .await
    {
        Ok(_) => panic!("blob referenced as tree must fail preflight"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("Expected Git tree"),
        "unexpected error: {err}"
    );

    // Helper to build a bare repo with a single crafted tree entry (raw mode + name + oid).
    let run_raw_tree_case =
        |case_name: &str, raw_tree_body: &[u8], setup_extra: Option<&dyn Fn(&gix::Repository)>| {
            let p = dir.path().join(case_name);
            let repo = gix::init_bare(&p).unwrap();
            if let Some(f) = setup_extra {
                f(&repo);
            }
            let tree_oid = repo
                .objects
                .write_buf(gix::objs::Kind::Tree, raw_tree_body)
                .unwrap();
            let c_bytes = format!(
                "tree {tree_oid}\nauthor T <t@e> 1730000000 +0000\ncommitter T <t@e> 1730000000 +0000\n\nmsg\n"
            );
            let c_oid = repo
                .objects
                .write_buf(gix::objs::Kind::Commit, c_bytes.as_bytes())
                .unwrap();
            write_test_git_refs(
                &repo,
                vec![(
                    "refs/heads/main".try_into().unwrap(),
                    gix::refs::Target::Object(c_oid),
                )],
            )
            .unwrap();
            (p, repo.into_sync())
        };

    let make_raw_entry = |mode: &[u8], name: &[u8], oid: gix::hash::ObjectId| -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(mode);
        b.push(b' ');
        b.extend_from_slice(name);
        b.push(0);
        b.extend_from_slice(oid.as_bytes());
        b
    };

    // Symlink target containing NUL byte fails preflight.
    let nul_link_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, b"bad\0link")
            .unwrap();
    let (p_nul, ts_nul) = run_raw_tree_case(
        "nul_symlink.git",
        &make_raw_entry(b"120000", b"lnk", nul_link_oid),
        Some(&|r: &gix::Repository| {
            r.objects
                .write_buf(gix::objs::Kind::Blob, b"bad\0link")
                .unwrap();
        }),
    );
    let err = match collect_git_graph(&ts_nul, &p_nul, &p_nul, false).await {
        Ok(_) => panic!("NUL symlink must fail preflight"),
        Err(err) => err,
    };
    assert!(err.to_string().contains("NUL"), "unexpected error: {err}");

    // Symlink pointing at a Tree object fails object-kind preflight.
    let empty_tree_oid = gix::hash::ObjectId::try_from(EMPTY_TREE_ID_BYTES.as_slice()).unwrap();
    let (p_link_kind, ts_link_kind) = run_raw_tree_case(
        "link_wrong_kind.git",
        &make_raw_entry(b"120000", b"lnk", empty_tree_oid),
        Some(&|r: &gix::Repository| {
            r.objects.write_buf(gix::objs::Kind::Tree, &[]).unwrap();
        }),
    );
    let err = match collect_git_graph(&ts_link_kind, &p_link_kind, &p_link_kind, false).await {
        Ok(_) => panic!("symlink pointing to tree must fail preflight"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("Expected Git blob for symlink"),
        "unexpected error: {err}"
    );

    // Blob entry pointing at a Tree object fails `find_header` object-kind preflight.
    let (p_blob_kind, ts_blob_kind) = run_raw_tree_case(
        "blob_wrong_kind.git",
        &make_raw_entry(b"100644", b"file.txt", empty_tree_oid),
        Some(&|r: &gix::Repository| {
            r.objects.write_buf(gix::objs::Kind::Tree, &[]).unwrap();
        }),
    );
    let err = match collect_git_graph(&ts_blob_kind, &p_blob_kind, &p_blob_kind, false).await {
        Ok(_) => panic!("blob entry pointing to tree must fail preflight"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("Expected Git blob"),
        "unexpected error: {err}"
    );

    // Missing blob object fails preflight.
    let missing_oid =
        gix::hash::ObjectId::from_hex(b"9999999999999999999999999999999999999999").unwrap();
    let (p_missing, ts_missing) = run_raw_tree_case(
        "missing_blob.git",
        &make_raw_entry(b"100644", b"missing.txt", missing_oid),
        None,
    );
    assert!(
        collect_git_graph(&ts_missing, &p_missing, &p_missing, false)
            .await
            .is_err(),
        "missing blob object must fail preflight"
    );

    // Invalid tree entry names (`""`, `.`, `..`, `.git`, `.GIT`, `.Git`, `git~1`, `.git.`,
    // `.g\u{200c}it`, `a/b`) and duplicate entry names fail.
    let ok_blob_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, b"ok").unwrap();
    for (idx, bad_name) in [
        b"".as_slice(),
        b".",
        b"..",
        b".git",
        b".GIT",
        b".Git",
        b"git~1",
        b".git.",
        ".g\u{200c}it".as_bytes(),
        b"a/b",
    ]
    .into_iter()
    .enumerate()
    {
        let (p_bad, ts_bad) = run_raw_tree_case(
            &format!("bad_name_{idx}.git"),
            &make_raw_entry(b"100644", bad_name, ok_blob_oid),
            Some(&|r: &gix::Repository| {
                r.objects.write_buf(gix::objs::Kind::Blob, b"ok").unwrap();
            }),
        );
        let err = match collect_git_graph(&ts_bad, &p_bad, &p_bad, false).await {
            Ok(_) => panic!("invalid tree entry name must fail preflight"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("Invalid filename"),
            "unexpected error: {err}"
        );
    }

    let dup_body = [
        make_raw_entry(b"100644", b"dup.txt", ok_blob_oid),
        make_raw_entry(b"100644", b"dup.txt", ok_blob_oid),
    ]
    .concat();
    let (p_dup, ts_dup) = run_raw_tree_case(
        "dup_name.git",
        &dup_body,
        Some(&|r: &gix::Repository| {
            r.objects.write_buf(gix::objs::Kind::Blob, b"ok").unwrap();
        }),
    );
    let err = match collect_git_graph(&ts_dup, &p_dup, &p_dup, false).await {
        Ok(_) => panic!("duplicate tree entry name must fail preflight"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("Duplicate filename"),
        "unexpected error: {err}"
    );

    // Historical non-canonical Git tree entry modes (`100664`, `100775`, `100645`, `040000`,
    // `0100644`, `120777`) and `treeNotSorted` entry order pass preflight cleanly.
    let ok_link_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, b"target.txt")
            .unwrap();
    let legacy_sub_body = make_raw_entry(b"100664", b"inner.txt", ok_blob_oid);
    let legacy_sub_oid = gix::objs::compute_hash(
        gix::hash::Kind::Sha1,
        gix::objs::Kind::Tree,
        &legacy_sub_body,
    )
    .unwrap();
    let legacy_root_body = [
        make_raw_entry(b"040000", b"foo", legacy_sub_oid),
        make_raw_entry(b"100664", b"foo-bar", ok_blob_oid),
        make_raw_entry(b"100775", b"exec.sh", ok_blob_oid),
        make_raw_entry(b"100645", b"other.txt", ok_blob_oid),
        make_raw_entry(b"0100644", b"padded.txt", ok_blob_oid),
        make_raw_entry(b"120777", b"sym", ok_link_oid),
    ]
    .concat();
    let (p_legacy, ts_legacy) = run_raw_tree_case(
        "legacy_modes_and_unsorted.git",
        &legacy_root_body,
        Some(&|r: &gix::Repository| {
            r.objects.write_buf(gix::objs::Kind::Blob, b"ok").unwrap();
            r.objects
                .write_buf(gix::objs::Kind::Blob, b"target.txt")
                .unwrap();
            r.objects
                .write_buf(gix::objs::Kind::Tree, &legacy_sub_body)
                .unwrap();
        }),
    );
    let collected_legacy = collect_git_graph(&ts_legacy, &p_legacy, &p_legacy, false)
        .await
        .expect("historical Git modes and treeNotSorted trees must pass preflight");
    assert_eq!(collected_legacy.blob_oids, vec![ok_blob_oid]);
    assert_eq!(
        collected_legacy.symlinks,
        vec![(ok_link_oid, "target.txt".to_string())]
    );

    // Unsupported special file modes (FIFO, socket, setuid, dir/submodule-with-perms, non-octal)
    // still fail preflight, and a legacy `120777` symlink named `.gitmodules` still trips symlink
    // filename validation.
    for (idx, bad_mode, expected_substr) in [
        (0, b"010644".as_slice(), "Unsupported Git tree entry mode"),
        (1, b"140755", "Unsupported Git tree entry mode"),
        (2, b"104755", "Unsupported Git tree entry mode"),
        (3, b"040755", "Unsupported Git tree entry mode"),
        (4, b"100844", "Failed to parse Git tree"),
        (5, b"160755", "Unsupported Git tree entry mode"),
    ] {
        let (p_mode, ts_mode) = run_raw_tree_case(
            &format!("bad_mode_{idx}.git"),
            &make_raw_entry(bad_mode, b"bad.txt", ok_blob_oid),
            Some(&|r: &gix::Repository| {
                r.objects.write_buf(gix::objs::Kind::Blob, b"ok").unwrap();
            }),
        );
        let err = match collect_git_graph(&ts_mode, &p_mode, &p_mode, false).await {
            Ok(_) => panic!(
                "unsupported tree mode {:?} must fail preflight",
                String::from_utf8_lossy(bad_mode)
            ),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains(expected_substr),
            "mode {:?}: unexpected error: {err}",
            String::from_utf8_lossy(bad_mode)
        );
    }

    let (p_legacy_gitmodules, ts_legacy_gitmodules) = run_raw_tree_case(
        "legacy_symlink_gitmodules.git",
        &make_raw_entry(b"120777", b".gitmodules", ok_link_oid),
        Some(&|r: &gix::Repository| {
            r.objects
                .write_buf(gix::objs::Kind::Blob, b"target.txt")
                .unwrap();
        }),
    );
    let err = match collect_git_graph(
        &ts_legacy_gitmodules,
        &p_legacy_gitmodules,
        &p_legacy_gitmodules,
        false,
    )
    .await
    {
        Ok(_) => panic!("120777 symlink named .gitmodules must fail preflight"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("Invalid filename"),
        "unexpected error for 120777 .gitmodules symlink: {err}"
    );

    // Empty `gpgsig` header fails in `collect_git_graph` preflight with commit OID before
    // any uploads run.
    let empty_gpgsig_bytes = format!(
        "tree {empty_tree_hex}\nauthor T <t@e> 1730000000 +0000\ncommitter T <t@e> 1730000000 +0000\ngpgsig \n\nmsg\n"
    );
    let (p_sig, ts_sig, empty_sig_oid) =
        make_bare_with_commit_bytes("empty_gpgsig.git", empty_gpgsig_bytes.as_bytes());
    let err = match collect_git_graph(&ts_sig, &p_sig, &p_sig, false).await {
        Ok(_) => panic!("empty gpgsig header must fail preflight"),
        Err(err) => err,
    };
    let sig_msg = err.to_string();
    assert!(
        sig_msg.contains(&empty_sig_oid.to_string()) && sig_msg.contains("gpgsig"),
        "unexpected error for empty gpgsig: {sig_msg}"
    );
}

#[tokio::test]
async fn op_store_digest_length_and_read_view_id_validation() {
    use std::sync::atomic::AtomicUsize;

    struct ConfigurableOpStore {
        reconcile_unimplemented: bool,
        reconcile_client_res_required: bool,
        reconcile_op_head: Vec<u8>,
        reconcile_current_heads: Vec<Vec<u8>>,
        get_op_heads: Vec<Vec<u8>>,
        read_op_view_id: Vec<u8>,
        read_view_resp_id: Vec<u8>,
        publish_unimplemented: bool,
        write_view_resp_id: Vec<u8>,
        write_op_resp_id: Vec<u8>,
        read_view_calls: Arc<AtomicUsize>,
        write_op_calls: Arc<AtomicUsize>,
        update_op_heads_calls: Arc<AtomicUsize>,
    }

    impl Default for ConfigurableOpStore {
        fn default() -> Self {
            Self {
                reconcile_unimplemented: false,
                reconcile_client_res_required: false,
                reconcile_op_head: vec![2; jj_server_common::OPERATION_ID_LENGTH],
                reconcile_current_heads: vec![vec![2; jj_server_common::OPERATION_ID_LENGTH]],
                get_op_heads: vec![vec![2; jj_server_common::OPERATION_ID_LENGTH]],
                read_op_view_id: vec![1; jj_server_common::VIEW_ID_LENGTH],
                read_view_resp_id: vec![1; jj_server_common::VIEW_ID_LENGTH],
                publish_unimplemented: false,
                write_view_resp_id: vec![3; jj_server_common::VIEW_ID_LENGTH],
                write_op_resp_id: vec![4; jj_server_common::OPERATION_ID_LENGTH],
                read_view_calls: Arc::new(AtomicUsize::new(0)),
                write_op_calls: Arc::new(AtomicUsize::new(0)),
                update_op_heads_calls: Arc::new(AtomicUsize::new(0)),
            }
        }
    }

    #[tonic::async_trait]
    impl OpStoreService for ConfigurableOpStore {
        async fn read_operation(
            &self,
            _request: Request<ReadOperationRequest>,
        ) -> Result<Response<ReadOperationResponse>, Status> {
            Ok(Response::new(ReadOperationResponse {
                operation: Some(Operation {
                    view_id: self.read_op_view_id.clone(),
                    parents: vec![jj_server_common::ROOT_OPERATION_ID_BYTES.to_vec()],
                    ..Default::default()
                }),
            }))
        }

        async fn write_operation(
            &self,
            _request: Request<WriteOperationRequest>,
        ) -> Result<Response<WriteOperationResponse>, Status> {
            self.write_op_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(WriteOperationResponse {
                operation_id: self.write_op_resp_id.clone(),
            }))
        }

        async fn resolve_operation_prefix(
            &self,
            _request: Request<ResolveOperationPrefixRequest>,
        ) -> Result<Response<ResolveOperationPrefixResponse>, Status> {
            Err(Status::unimplemented("resolve_operation_prefix"))
        }

        async fn read_view(
            &self,
            _request: Request<ReadViewRequest>,
        ) -> Result<Response<ReadViewResponse>, Status> {
            self.read_view_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(ReadViewResponse {
                view_id: self.read_view_resp_id.clone(),
                view: Some(jj_server_common::op_store::View {
                    head_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
                    wc_commit_ids: HashMap::new(),
                    local_bookmarks: HashMap::new(),
                    remote_bookmarks: HashMap::new(),
                }),
            }))
        }

        async fn write_view(
            &self,
            _request: Request<WriteViewRequest>,
        ) -> Result<Response<WriteViewResponse>, Status> {
            Ok(Response::new(WriteViewResponse {
                view_id: self.write_view_resp_id.clone(),
            }))
        }

        async fn get_op_heads(
            &self,
            _request: Request<GetOpHeadsRequest>,
        ) -> Result<Response<GetOpHeadsResponse>, Status> {
            Ok(Response::new(GetOpHeadsResponse {
                op_head_ids: self.get_op_heads.clone(),
            }))
        }

        async fn update_op_heads(
            &self,
            _request: Request<UpdateOpHeadsRequest>,
        ) -> Result<Response<UpdateOpHeadsResponse>, Status> {
            self.update_op_heads_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(UpdateOpHeadsResponse::default()))
        }

        async fn reconcile_op_heads(
            &self,
            _request: Request<ReconcileOpHeadsRequest>,
        ) -> Result<Response<ReconcileOpHeadsResponse>, Status> {
            if self.reconcile_unimplemented {
                return Err(Status::unimplemented("reconcile_op_heads"));
            }
            Ok(Response::new(ReconcileOpHeadsResponse {
                op_head: self.reconcile_op_head.clone(),
                client_resolution_required: self.reconcile_client_res_required,
                current_op_head_ids: self.reconcile_current_heads.clone(),
            }))
        }

        async fn publish_operation(
            &self,
            _request: Request<PublishOperationRequest>,
        ) -> Result<Response<PublishOperationResponse>, Status> {
            if self.publish_unimplemented {
                return Err(Status::unimplemented("publish_operation"));
            }
            Ok(Response::new(PublishOperationResponse {
                replayed: false,
                workspace: None,
                view_id: vec![3; jj_server_common::VIEW_ID_LENGTH],
                operation_id: vec![4; jj_server_common::OPERATION_ID_LENGTH],
                current_op_head_ids: vec![vec![4; jj_server_common::OPERATION_ID_LENGTH]],
            }))
        }
    }

    let spawn_store = |store: ConfigurableOpStore| async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let incoming = futures::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        let backend = MockBackendService {
            commits: HashMap::new(),
            trees: HashMap::new(),
            files: HashMap::new(),
        };
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(OpStoreServiceServer::new(store))
                .add_service(
                    jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                        backend,
                    ),
                )
                .serve_with_incoming(incoming),
        );
        url
    };

    // `resolve_single_op_head` rejects wrong-length operation IDs from ReconcileOpHeads and GetOpHeads.
    for (label, store) in [
        (
            "bad ReconcileOpHeads.op_head",
            ConfigurableOpStore {
                reconcile_op_head: vec![2; 4],
                ..Default::default()
            },
        ),
        (
            "bad ReconcileOpHeads.current_op_head_ids",
            ConfigurableOpStore {
                reconcile_client_res_required: true,
                reconcile_current_heads: vec![vec![2; 64]],
                ..Default::default()
            },
        ),
        (
            "bad GetOpHeads.op_head_ids",
            ConfigurableOpStore {
                reconcile_unimplemented: true,
                get_op_heads: vec![vec![2; 8]],
                ..Default::default()
            },
        ),
    ] {
        let url = spawn_store(store).await;
        let mut client = connect_op_store_client(url).await.unwrap();
        let err = resolve_single_op_head(&mut client, "repo")
            .await
            .expect_err("wrong-length operation ID must fail");
        assert!(
            err.to_string().contains("must be 16 bytes"),
            "{label}: unexpected error: {err}"
        );
    }

    // Wrong-length `op.view_id` fails before `ReadView` for both import publish and export.
    {
        let read_view_calls = Arc::new(AtomicUsize::new(0));
        let url = spawn_store(ConfigurableOpStore {
            read_op_view_id: vec![1; 64],
            read_view_calls: Arc::clone(&read_view_calls),
            ..Default::default()
        })
        .await;
        let mut op_client = connect_op_store_client(url.clone()).await.unwrap();
        let err = publish_imported_refs(
            &mut op_client,
            None,
            "repo",
            &[],
            &HashSet::new(),
            &HashMap::new(),
            &BTreeMap::new(),
            &BTreeMap::new(),
        )
        .await
        .expect_err("wrong-length op.view_id must fail publish_imported_refs");
        assert!(
            err.to_string().contains("must be 16 bytes"),
            "unexpected error: {err}"
        );

        let dir = tempfile::tempdir().unwrap();
        let exp_err = GitExporter::new(GitExportOptions {
            git_dir: dir.path().join("bad_view_id.git"),
            server_url: url,
            repo_id: "repo".to_string(),
            project_id: None,
            bare: true,
            force: false,
        })
        .run()
        .await
        .expect_err("wrong-length op.view_id must fail GitExporter");
        assert!(
            exp_err.to_string().contains("must be 16 bytes"),
            "unexpected error: {exp_err}"
        );
        assert_eq!(
            read_view_calls.load(Ordering::SeqCst),
            0,
            "ReadView must not be called when op.view_id has invalid length"
        );
    }

    // Mismatched `ReadViewResponse.view_id` fails both import publish and export; empty
    // `ReadViewResponse.view_id` remains accepted for backwards compatibility.
    {
        let url = spawn_store(ConfigurableOpStore {
            read_view_resp_id: vec![9; jj_server_common::VIEW_ID_LENGTH],
            ..Default::default()
        })
        .await;
        let mut op_client = connect_op_store_client(url.clone()).await.unwrap();
        let err = publish_imported_refs(
            &mut op_client,
            None,
            "repo",
            &[],
            &HashSet::new(),
            &HashMap::new(),
            &BTreeMap::new(),
            &BTreeMap::new(),
        )
        .await
        .expect_err("mismatched ReadViewResponse.view_id must fail publish_imported_refs");
        assert!(
            err.to_string().contains("did not match requested"),
            "unexpected error: {err}"
        );

        let dir = tempfile::tempdir().unwrap();
        let exp_err = GitExporter::new(GitExportOptions {
            git_dir: dir.path().join("mismatched_view_id.git"),
            server_url: url,
            repo_id: "repo".to_string(),
            project_id: None,
            bare: true,
            force: false,
        })
        .run()
        .await
        .expect_err("mismatched ReadViewResponse.view_id must fail GitExporter");
        assert!(
            exp_err.to_string().contains("did not match requested"),
            "unexpected error: {exp_err}"
        );

        let compat_url = spawn_store(ConfigurableOpStore {
            read_view_resp_id: Vec::new(),
            ..Default::default()
        })
        .await;
        let mut compat_client = connect_op_store_client(compat_url).await.unwrap();
        publish_imported_refs(
            &mut compat_client,
            None,
            "repo",
            &[],
            &HashSet::new(),
            &HashMap::new(),
            &BTreeMap::new(),
            &BTreeMap::new(),
        )
        .await
        .expect("empty ReadViewResponse.view_id must stay accepted");
    }

    // Fallback WriteView / WriteOperation path rejects wrong-length returned IDs before the
    // subsequent write RPC runs.
    {
        let write_op_calls = Arc::new(AtomicUsize::new(0));
        let url = spawn_store(ConfigurableOpStore {
            publish_unimplemented: true,
            write_view_resp_id: vec![3; 5],
            write_op_calls: Arc::clone(&write_op_calls),
            ..Default::default()
        })
        .await;
        let mut op_client = connect_op_store_client(url).await.unwrap();
        let err = publish_imported_refs(
            &mut op_client,
            None,
            "repo",
            &[],
            &HashSet::new(),
            &HashMap::new(),
            &BTreeMap::new(),
            &BTreeMap::new(),
        )
        .await
        .expect_err("wrong-length WriteViewResponse.view_id must fail");
        assert!(
            err.to_string().contains("WriteViewResponse.view_id"),
            "unexpected error: {err}"
        );
        assert_eq!(write_op_calls.load(Ordering::SeqCst), 0);
    }
    {
        let update_calls = Arc::new(AtomicUsize::new(0));
        let url = spawn_store(ConfigurableOpStore {
            publish_unimplemented: true,
            write_op_resp_id: vec![4; 5],
            update_op_heads_calls: Arc::clone(&update_calls),
            ..Default::default()
        })
        .await;
        let mut op_client = connect_op_store_client(url).await.unwrap();
        let err = publish_imported_refs(
            &mut op_client,
            None,
            "repo",
            &[],
            &HashSet::new(),
            &HashMap::new(),
            &BTreeMap::new(),
            &BTreeMap::new(),
        )
        .await
        .expect_err("wrong-length WriteOperationResponse.operation_id must fail");
        assert!(
            err.to_string()
                .contains("WriteOperationResponse.operation_id"),
            "unexpected error: {err}"
        );
        assert_eq!(update_calls.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn build_git_tree_entries_rejects_dot_git_entry_names() {
    let dir = tempfile::tempdir().unwrap();
    let repo = gix::init_bare(dir.path()).unwrap();
    let blob_oid = repo
        .objects
        .write_buf(gix::objs::Kind::Blob, b"ok")
        .unwrap();

    let mut tree_oids = Vec::new();
    for bad_name in [b".git".as_slice(), b".GIT", b".Git"] {
        let mut raw_tree = Vec::new();
        raw_tree.extend_from_slice(b"100644 ");
        raw_tree.extend_from_slice(bad_name);
        raw_tree.push(0);
        raw_tree.extend_from_slice(blob_oid.as_bytes());
        let tree_oid = repo
            .objects
            .write_buf(gix::objs::Kind::Tree, &raw_tree)
            .unwrap();
        tree_oids.push((bad_name, tree_oid));
    }

    for (bad_name, tree_oid) in tree_oids {
        let err = build_git_tree_entries(&repo, tree_oid)
            .expect_err("build_git_tree_entries must reject .git case-insensitively");
        assert!(
            err.to_string().contains("Invalid filename"),
            "bad name {:?}: unexpected error: {err}",
            gix::bstr::BStr::new(bad_name)
        );
    }
}

#[tokio::test]
async fn commit_parent_cache_and_publish_prefetch_frontier_concurrently_with_bound() {
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    struct InFlightGuard {
        in_flight: Arc<AtomicUsize>,
    }

    impl Drop for InFlightGuard {
        fn drop(&mut self) {
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
        }
    }

    struct ConcurrentReadCommitBackend {
        commits: HashMap<Vec<u8>, Commit>,
        calls: Arc<std::sync::Mutex<HashMap<Vec<u8>, usize>>>,
        in_flight: Arc<AtomicUsize>,
        peak_in_flight: Arc<AtomicUsize>,
        barrier: Option<(HashSet<Vec<u8>>, Arc<tokio::sync::Barrier>)>,
    }

    #[tonic::async_trait]
    impl jj_server_common::backend::backend_service_server::BackendService
        for ConcurrentReadCommitBackend
    {
        type ReadFileStream = futures::stream::Iter<
            std::vec::IntoIter<Result<jj_server_common::backend::ReadFileResponse, Status>>,
        >;

        async fn register_project(
            &self,
            _request: Request<jj_server_common::backend::RegisterProjectRequest>,
        ) -> Result<Response<jj_server_common::backend::RegisterProjectResponse>, Status> {
            Err(Status::unimplemented("register_project"))
        }

        async fn register_repository(
            &self,
            _request: Request<RegisterRepositoryRequest>,
        ) -> Result<Response<jj_server_common::backend::RegisterRepositoryResponse>, Status>
        {
            Err(Status::unimplemented("register_repository"))
        }

        async fn delete_repository(
            &self,
            _request: Request<jj_server_common::backend::DeleteRepositoryRequest>,
        ) -> Result<Response<jj_server_common::backend::DeleteRepositoryResponse>, Status> {
            Err(Status::unimplemented("delete_repository"))
        }

        async fn read_commit(
            &self,
            request: Request<ReadCommitRequest>,
        ) -> Result<Response<jj_server_common::backend::ReadCommitResponse>, Status> {
            let cid = request.into_inner().commit_id;
            *self.calls.lock().unwrap().entry(cid.clone()).or_insert(0) += 1;

            let active = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak_in_flight.fetch_max(active, Ordering::SeqCst);
            let _guard = InFlightGuard {
                in_flight: Arc::clone(&self.in_flight),
            };

            if let Some((barrier_ids, barrier)) = &self.barrier
                && barrier_ids.contains(&cid)
            {
                tokio::time::timeout(Duration::from_secs(5), barrier.wait())
                    .await
                    .map_err(|_| {
                        Status::deadline_exceeded(format!(
                            "timed out waiting for concurrent ReadCommit barrier on {}",
                            hex::encode(&cid)
                        ))
                    })?;
            } else {
                tokio::task::yield_now().await;
            }

            let commit = self.commits.get(&cid).cloned().ok_or_else(|| {
                Status::not_found(format!("missing commit {}", hex::encode(&cid)))
            })?;
            Ok(Response::new(
                jj_server_common::backend::ReadCommitResponse {
                    commit: Some(commit),
                },
            ))
        }

        async fn write_commit(
            &self,
            _request: Request<WriteCommitRequest>,
        ) -> Result<Response<jj_server_common::backend::WriteCommitResponse>, Status> {
            Err(Status::unimplemented("write_commit"))
        }

        async fn list_commits(
            &self,
            _request: Request<jj_server_common::backend::ListCommitsRequest>,
        ) -> Result<Response<jj_server_common::backend::ListCommitsResponse>, Status> {
            Err(Status::unimplemented("list_commits"))
        }

        async fn resolve_commit_prefix(
            &self,
            _request: Request<jj_server_common::backend::ResolveCommitPrefixRequest>,
        ) -> Result<Response<jj_server_common::backend::ResolveCommitPrefixResponse>, Status>
        {
            Err(Status::unimplemented("resolve_commit_prefix"))
        }

        async fn resolve_change_prefix(
            &self,
            _request: Request<jj_server_common::backend::ResolveChangePrefixRequest>,
        ) -> Result<Response<jj_server_common::backend::ResolveChangePrefixResponse>, Status>
        {
            Err(Status::unimplemented("resolve_change_prefix"))
        }

        async fn read_tree(
            &self,
            _request: Request<ReadTreeRequest>,
        ) -> Result<Response<jj_server_common::backend::ReadTreeResponse>, Status> {
            Err(Status::unimplemented("read_tree"))
        }

        async fn write_tree(
            &self,
            _request: Request<WriteTreeRequest>,
        ) -> Result<Response<jj_server_common::backend::WriteTreeResponse>, Status> {
            Err(Status::unimplemented("write_tree"))
        }

        async fn read_file(
            &self,
            _request: Request<ReadFileRequest>,
        ) -> Result<Response<Self::ReadFileStream>, Status> {
            Err(Status::unimplemented("read_file"))
        }

        async fn write_file(
            &self,
            _request: Request<WriteFileRequest>,
        ) -> Result<Response<jj_server_common::backend::WriteFileResponse>, Status> {
            Err(Status::unimplemented("write_file"))
        }

        async fn write_file_stream(
            &self,
            _request: Request<tonic::Streaming<WriteFileChunk>>,
        ) -> Result<Response<jj_server_common::backend::WriteFileResponse>, Status> {
            Err(Status::unimplemented("write_file_stream"))
        }

        async fn read_symlink(
            &self,
            _request: Request<ReadSymlinkRequest>,
        ) -> Result<Response<jj_server_common::backend::ReadSymlinkResponse>, Status> {
            Err(Status::unimplemented("read_symlink"))
        }

        async fn write_symlink(
            &self,
            _request: Request<WriteSymlinkRequest>,
        ) -> Result<Response<jj_server_common::backend::WriteSymlinkResponse>, Status> {
            Err(Status::unimplemented("write_symlink"))
        }

        async fn write_files(
            &self,
            _request: tonic::Request<jj_server_common::backend::WriteFilesRequest>,
        ) -> Result<tonic::Response<jj_server_common::backend::WriteFilesResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("unused"))
        }

        async fn batch_write(
            &self,
            _request: tonic::Request<jj_server_common::backend::BatchWriteRequest>,
        ) -> Result<tonic::Response<jj_server_common::backend::BatchWriteResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("unused"))
        }
    }

    let make_id = |tag: u8, idx: u8| {
        let mut id = vec![tag; COMMIT_ID_LENGTH];
        id[COMMIT_ID_LENGTH - 1] = idx;
        id
    };
    let make_commit = |id: &Vec<u8>, parents: Vec<Vec<u8>>| Commit {
        commit_id: id.clone(),
        change_id: vec![id[0]; CHANGE_ID_LENGTH],
        parent_commit_ids: parents,
        root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
        ..Default::default()
    };

    // Case 1: cached path reaches `ancestor` with zero `ReadCommit` RPCs even when an uncached
    // sibling parent appears earlier in the parent list.
    {
        let ancestor = make_id(0x10, 1);
        let cached_mid = make_id(0x10, 2);
        let uncached_sibling = make_id(0x10, 3);
        let descendant = make_id(0x10, 4);

        let calls = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let backend = ConcurrentReadCommitBackend {
            commits: HashMap::from([(
                uncached_sibling.clone(),
                make_commit(&uncached_sibling, vec![ROOT_COMMIT_ID_BYTES.to_vec()]),
            )]),
            calls: Arc::clone(&calls),
            in_flight: Arc::new(AtomicUsize::new(0)),
            peak_in_flight: Arc::new(AtomicUsize::new(0)),
            barrier: None,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let incoming = futures::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(
                    jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                        backend,
                    ),
                )
                .serve_with_incoming(incoming),
        );

        let mut client = connect_backend_client(url).await.unwrap();
        let mut cache = CommitParentCache::new(&HashMap::from([
            (
                descendant.clone(),
                vec![uncached_sibling, cached_mid.clone()],
            ),
            (cached_mid, vec![ancestor.clone()]),
        ]));
        assert!(
            cache
                .is_ancestor(&ancestor, &descendant, &mut Some((&mut client, "proj")))
                .await
                .unwrap()
        );
        assert!(
            calls.lock().unwrap().is_empty(),
            "cached path to ancestor must make zero ReadCommit RPCs"
        );
    }

    // Case 2: `CommitParentCache::is_ancestor` fetches an uncached multi-parent frontier
    // concurrently (proven via a Barrier of 4) and bounds peak concurrency to `CONCURRENT_UPLOADS`
    // on a >16-parent fanout commit.
    {
        let target = make_id(0x20, 0);
        let merge4 = make_id(0x20, 1);
        let four_parents: Vec<Vec<u8>> = (1..=4).map(|i| make_id(0x21, i)).collect();
        let mut commits = HashMap::new();
        for (idx, p) in four_parents.iter().enumerate() {
            let parents = if idx == 3 {
                vec![target.clone()]
            } else {
                vec![ROOT_COMMIT_ID_BYTES.to_vec()]
            };
            commits.insert(p.clone(), make_commit(p, parents));
        }

        let calls = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let peak = Arc::new(AtomicUsize::new(0));
        let barrier_set: HashSet<Vec<u8>> = four_parents.iter().cloned().collect();
        let backend = ConcurrentReadCommitBackend {
            commits,
            calls: Arc::clone(&calls),
            in_flight: Arc::new(AtomicUsize::new(0)),
            peak_in_flight: Arc::clone(&peak),
            barrier: Some((barrier_set, Arc::new(tokio::sync::Barrier::new(4)))),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let incoming = futures::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(
                    jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                        backend,
                    ),
                )
                .serve_with_incoming(incoming),
        );

        let mut client = connect_backend_client(url).await.unwrap();
        let mut cache = CommitParentCache::new(&HashMap::from([(merge4.clone(), four_parents)]));
        assert!(
            cache
                .is_ancestor(&target, &merge4, &mut Some((&mut client, "proj")))
                .await
                .unwrap()
        );
        assert_eq!(peak.load(Ordering::SeqCst), 4);
        assert_eq!(calls.lock().unwrap().len(), 4);
    }

    {
        let fanout_count = CONCURRENT_UPLOADS + 8;
        let unrelated = make_id(0x30, 0);
        let fanout_merge = make_id(0x30, 1);
        let fanout_parents: Vec<Vec<u8>> =
            (0..fanout_count as u8).map(|i| make_id(0x31, i)).collect();
        let commits: HashMap<Vec<u8>, Commit> = fanout_parents
            .iter()
            .map(|p| {
                (
                    p.clone(),
                    make_commit(p, vec![ROOT_COMMIT_ID_BYTES.to_vec()]),
                )
            })
            .collect();

        let calls = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let peak = Arc::new(AtomicUsize::new(0));
        // Require the first full batch of `CONCURRENT_UPLOADS` parents to execute concurrently.
        let barrier_set: HashSet<Vec<u8>> = fanout_parents[..CONCURRENT_UPLOADS]
            .iter()
            .cloned()
            .collect();
        let backend = ConcurrentReadCommitBackend {
            commits,
            calls: Arc::clone(&calls),
            in_flight: Arc::new(AtomicUsize::new(0)),
            peak_in_flight: Arc::clone(&peak),
            barrier: Some((
                barrier_set,
                Arc::new(tokio::sync::Barrier::new(CONCURRENT_UPLOADS)),
            )),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let incoming = futures::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(
                    jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                        backend,
                    ),
                )
                .serve_with_incoming(incoming),
        );

        let mut client = connect_backend_client(url).await.unwrap();
        let mut cache = CommitParentCache::new(&HashMap::from([(
            fanout_merge.clone(),
            fanout_parents.clone(),
        )]));
        assert!(
            !cache
                .is_ancestor(&unrelated, &fanout_merge, &mut Some((&mut client, "proj")))
                .await
                .unwrap()
        );
        assert_eq!(peak.load(Ordering::SeqCst), CONCURRENT_UPLOADS);
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), fanout_count);
        for p in &fanout_parents {
            assert_eq!(recorded.get(p), Some(&1));
        }
    }

    // Case 3: `publish_imported_refs` prefetches >16 existing non-imported heads concurrently
    // while bounding peak in-flight RPCs to `CONCURRENT_UPLOADS` and pruning imported heads
    // discovered as ancestors of existing heads.
    {
        let existing_count = CONCURRENT_UPLOADS + 4;
        let imported_head = make_id(0x40, 0);
        let existing_heads: Vec<Vec<u8>> = (0..existing_count as u8)
            .map(|i| make_id(0x41, i))
            .collect();
        let mut commits = HashMap::new();
        for (idx, head) in existing_heads.iter().enumerate() {
            let parents = if idx == 0 {
                vec![imported_head.clone()]
            } else {
                vec![ROOT_COMMIT_ID_BYTES.to_vec()]
            };
            commits.insert(head.clone(), make_commit(head, parents));
        }

        let calls = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let peak = Arc::new(AtomicUsize::new(0));
        let barrier_set: HashSet<Vec<u8>> = existing_heads[..CONCURRENT_UPLOADS]
            .iter()
            .cloned()
            .collect();
        let backend = ConcurrentReadCommitBackend {
            commits,
            calls: Arc::clone(&calls),
            in_flight: Arc::new(AtomicUsize::new(0)),
            peak_in_flight: Arc::clone(&peak),
            barrier: Some((
                barrier_set,
                Arc::new(tokio::sync::Barrier::new(CONCURRENT_UPLOADS)),
            )),
        };

        let published_view = Arc::new(std::sync::Mutex::new(None));
        let op_store = MockOpStoreService {
            initial_view: jj_server_common::op_store::View {
                head_ids: existing_heads.clone(),
                wc_commit_ids: HashMap::new(),
                local_bookmarks: HashMap::new(),
                remote_bookmarks: HashMap::new(),
            },
            published_view: Arc::clone(&published_view),
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let incoming = futures::stream::unfold(listener, |listener| async move {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(OpStoreServiceServer::new(op_store))
                .add_service(
                    jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                        backend,
                    ),
                )
                .serve_with_incoming(incoming),
        );

        let mut op_client = connect_op_store_client(url.clone()).await.unwrap();
        let mut backend_client = connect_backend_client(url).await.unwrap();
        let imported_parents =
            HashMap::from([(imported_head.clone(), vec![ROOT_COMMIT_ID_BYTES.to_vec()])]);
        let no_branches = BTreeMap::new();
        publish_imported_refs(
            &mut op_client,
            Some((&mut backend_client, "proj")),
            "repo",
            std::slice::from_ref(&imported_head),
            &HashSet::new(),
            &imported_parents,
            &no_branches,
            &no_branches,
        )
        .await
        .expect("publish_imported_refs must succeed with concurrent frontier prefetching");

        assert_eq!(peak.load(Ordering::SeqCst), CONCURRENT_UPLOADS);
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), existing_count);
        for h in &existing_heads {
            assert_eq!(recorded.get(h), Some(&1));
        }

        let view = published_view
            .lock()
            .unwrap()
            .clone()
            .expect("view must be published");
        let head_set: HashSet<Vec<u8>> = view.head_ids.into_iter().collect();
        assert!(!head_set.contains(&imported_head));
        assert_eq!(head_set, existing_heads.into_iter().collect());
    }
}

#[tokio::test]
async fn commit_parent_cache_rejects_mismatched_commit_id_and_handles_remote_cycles() {
    let make_id = |b: u8| vec![b; COMMIT_ID_LENGTH];
    let requested = make_id(0x51);
    let wrong_id = make_id(0x52);
    let target = make_id(0x53);

    let cyc_a = make_id(0x61);
    let cyc_b = make_id(0x62);
    let unrelated = make_id(0x63);

    let read_commit_calls = Arc::new(std::sync::Mutex::new(HashMap::new()));
    let backend = ValidationMockBackendService {
        commits: HashMap::from([
            // Mismatched non-empty `commit_id` in response for `requested`.
            (
                requested.clone(),
                Commit {
                    commit_id: wrong_id,
                    change_id: vec![0x51; CHANGE_ID_LENGTH],
                    parent_commit_ids: vec![target.clone()],
                    root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
                    ..Default::default()
                },
            ),
            // Remote commit-graph 2-cycle: `cyc_a -> cyc_b -> cyc_a`.
            (
                cyc_a.clone(),
                Commit {
                    commit_id: cyc_a.clone(),
                    change_id: vec![0x61; CHANGE_ID_LENGTH],
                    parent_commit_ids: vec![cyc_b.clone()],
                    root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
                    ..Default::default()
                },
            ),
            (
                cyc_b.clone(),
                Commit {
                    commit_id: cyc_b.clone(),
                    change_id: vec![0x62; CHANGE_ID_LENGTH],
                    parent_commit_ids: vec![cyc_a.clone()],
                    root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
                    ..Default::default()
                },
            ),
        ]),
        trees: HashMap::new(),
        files: HashMap::new(),
        chunked_files: HashMap::new(),
        symlinks: HashMap::new(),
        read_commit_calls: Arc::clone(&read_commit_calls),
        read_tree_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        read_file_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );

    let mut client = connect_backend_client(url).await.unwrap();
    let mut cache = CommitParentCache::new(&HashMap::new());

    // Mismatched `commit_id` in `ReadCommitResponse` fails closed and leaves cache unpopulated.
    let mismatch_err = cache
        .is_ancestor(&target, &requested, &mut Some((&mut client, "proj")))
        .await
        .expect_err("mismatched ReadCommit commit_id must fail");
    assert!(
        mismatch_err.to_string().contains("did not match requested"),
        "unexpected error: {mismatch_err}"
    );
    let uncached_err = cache
        .is_ancestor(&target, &requested, &mut None)
        .await
        .expect_err("rejected commit_id must not be inserted into CommitParentCache");
    assert!(
        uncached_err.to_string().contains("missing backend client"),
        "unexpected error: {uncached_err}"
    );

    // Remote commit-graph cycle (`cyc_a -> cyc_b -> cyc_a`) terminates cleanly with `Ok(false)`
    // and fetches each commit in the cycle at most once.
    assert!(
        !cache
            .is_ancestor(&unrelated, &cyc_a, &mut Some((&mut client, "proj")))
            .await
            .expect("remote commit-graph cycle must terminate cleanly")
    );
    let calls = read_commit_calls.lock().unwrap();
    assert_eq!(calls.get(&cyc_a), Some(&1));
    assert_eq!(calls.get(&cyc_b), Some(&1));
}

#[test]
fn validate_git_tree_entry_name_rejects_cross_platform_dot_git_variants_and_allows_normal_names() {
    use gix::validate::path::component::Mode;

    for bad_name in [
        "",
        ".",
        "..",
        "a/b",
        "nul\0byte",
        ".git",
        ".GIT",
        ".Git",
        "git~1",
        "GIT~1",
        ".git.",
        ".git ",
        ".git::$DATA",
        ".g\u{200c}it",
        ".\u{feff}git",
    ] {
        assert!(
            validate_git_tree_entry_name(bad_name, None).is_err(),
            "expected {bad_name:?} to be rejected"
        );
    }

    // Symlinked `.gitmodules` (and NTFS 8.3 alias `gitmod~1`) must be rejected while regular
    // `.gitmodules` is allowed.
    for bad_sym in [".gitmodules", "gitmod~1"] {
        assert!(
            validate_git_tree_entry_name(bad_sym, Some(Mode::Symlink)).is_err(),
            "symlinked {bad_sym:?} must be rejected"
        );
    }
    assert!(
        validate_git_tree_entry_name(".gitmodules", None).is_ok(),
        "regular .gitmodules must be allowed"
    );

    for ok_name in [
        "README.md",
        ".gitignore",
        ".github",
        "src",
        "hello-world_1.txt",
        "日本語.txt",
    ] {
        assert!(
            validate_git_tree_entry_name(ok_name, None).is_ok(),
            "expected {ok_name:?} to be allowed"
        );
    }

    // Valid POSIX filenames like `aux.rs` and `foo:bar` must remain allowed on non-Windows hosts
    // (`protect_windows: cfg!(windows)`), while Windows rejects them.
    for posix_only in ["aux.rs", "foo:bar", "a\\b"] {
        if cfg!(windows) {
            assert!(
                validate_git_tree_entry_name(posix_only, None).is_err(),
                "expected {posix_only:?} to be rejected on Windows"
            );
        } else {
            assert!(
                validate_git_tree_entry_name(posix_only, None).is_ok(),
                "expected {posix_only:?} to be allowed on non-Windows"
            );
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn git_importer_skips_non_utf8_refs_and_imports_valid_utf8_refs() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    use jj_server_common::backend::{
        RegisterProjectRequest, RegisterProjectResponse, RegisterRepositoryResponse,
        WriteCommitResponse, WriteFileResponse, WriteSymlinkResponse, WriteTreeResponse,
    };
    use jj_server_common::op_store::op_store_service_server::OpStoreServiceServer;

    struct RecordingImportBackend;

    #[tonic::async_trait]
    impl jj_server_common::backend::backend_service_server::BackendService for RecordingImportBackend {
        type ReadFileStream = futures::stream::Iter<
            std::vec::IntoIter<Result<jj_server_common::backend::ReadFileResponse, Status>>,
        >;

        async fn register_project(
            &self,
            _request: Request<RegisterProjectRequest>,
        ) -> Result<Response<RegisterProjectResponse>, Status> {
            Err(Status::unimplemented("register_project"))
        }

        async fn register_repository(
            &self,
            request: Request<RegisterRepositoryRequest>,
        ) -> Result<Response<RegisterRepositoryResponse>, Status> {
            let req = request.into_inner();
            Ok(Response::new(RegisterRepositoryResponse {
                repo_id: req.repo_id.unwrap_or_else(|| "repo".to_string()),
                project_id: req.project_id,
            }))
        }

        async fn delete_repository(
            &self,
            _request: Request<jj_server_common::backend::DeleteRepositoryRequest>,
        ) -> Result<Response<jj_server_common::backend::DeleteRepositoryResponse>, Status> {
            Err(Status::unimplemented("delete_repository"))
        }

        async fn read_commit(
            &self,
            _request: Request<ReadCommitRequest>,
        ) -> Result<Response<jj_server_common::backend::ReadCommitResponse>, Status> {
            Err(Status::not_found("not found"))
        }

        async fn write_commit(
            &self,
            request: Request<WriteCommitRequest>,
        ) -> Result<Response<WriteCommitResponse>, Status> {
            let commit = request.into_inner().commit.unwrap();
            let oid = gix::objs::compute_hash(
                gix::hash::Kind::Sha1,
                gix::objs::Kind::Commit,
                &commit.raw_git_commit,
            )
            .unwrap();
            Ok(Response::new(WriteCommitResponse {
                commit_id: oid.as_bytes().to_vec(),
            }))
        }

        async fn list_commits(
            &self,
            _request: Request<jj_server_common::backend::ListCommitsRequest>,
        ) -> Result<Response<jj_server_common::backend::ListCommitsResponse>, Status> {
            Err(Status::unimplemented("list_commits"))
        }

        async fn resolve_commit_prefix(
            &self,
            _request: Request<jj_server_common::backend::ResolveCommitPrefixRequest>,
        ) -> Result<Response<jj_server_common::backend::ResolveCommitPrefixResponse>, Status>
        {
            Err(Status::unimplemented("resolve_commit_prefix"))
        }

        async fn resolve_change_prefix(
            &self,
            _request: Request<jj_server_common::backend::ResolveChangePrefixRequest>,
        ) -> Result<Response<jj_server_common::backend::ResolveChangePrefixResponse>, Status>
        {
            Err(Status::unimplemented("resolve_change_prefix"))
        }

        async fn read_tree(
            &self,
            _request: Request<ReadTreeRequest>,
        ) -> Result<Response<jj_server_common::backend::ReadTreeResponse>, Status> {
            Err(Status::unimplemented("read_tree"))
        }

        async fn write_tree(
            &self,
            _request: Request<WriteTreeRequest>,
        ) -> Result<Response<WriteTreeResponse>, Status> {
            Ok(Response::new(WriteTreeResponse {
                tree_id: EMPTY_TREE_ID_BYTES.to_vec(),
            }))
        }

        async fn read_file(
            &self,
            _request: Request<ReadFileRequest>,
        ) -> Result<Response<Self::ReadFileStream>, Status> {
            Err(Status::unimplemented("read_file"))
        }

        async fn write_file(
            &self,
            _request: Request<WriteFileRequest>,
        ) -> Result<Response<WriteFileResponse>, Status> {
            Err(Status::unimplemented("write_file"))
        }

        async fn write_file_stream(
            &self,
            _request: Request<tonic::Streaming<WriteFileChunk>>,
        ) -> Result<Response<WriteFileResponse>, Status> {
            Err(Status::unimplemented("write_file_stream"))
        }

        async fn read_symlink(
            &self,
            _request: Request<ReadSymlinkRequest>,
        ) -> Result<Response<jj_server_common::backend::ReadSymlinkResponse>, Status> {
            Err(Status::unimplemented("read_symlink"))
        }

        async fn write_symlink(
            &self,
            _request: Request<WriteSymlinkRequest>,
        ) -> Result<Response<WriteSymlinkResponse>, Status> {
            Err(Status::unimplemented("write_symlink"))
        }

        async fn write_files(
            &self,
            _request: tonic::Request<jj_server_common::backend::WriteFilesRequest>,
        ) -> Result<tonic::Response<jj_server_common::backend::WriteFilesResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("unused"))
        }

        async fn batch_write(
            &self,
            _request: tonic::Request<jj_server_common::backend::BatchWriteRequest>,
        ) -> Result<tonic::Response<jj_server_common::backend::BatchWriteResponse>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("unused"))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let repo_dir = dir.path().join("non_utf8_ref.git");
    let repo = gix::init_bare(&repo_dir).unwrap();
    let empty_tree = repo.objects.write_buf(gix::objs::Kind::Tree, &[]).unwrap();
    let commit_obj = gix::objs::Commit {
        tree: empty_tree,
        parents: Default::default(),
        author: gix::actor::Signature {
            name: "Test".into(),
            email: "test@example.com".into(),
            time: gix::date::Time::new(1_730_000_000, 0),
        },
        committer: gix::actor::Signature {
            name: "Test".into(),
            email: "test@example.com".into(),
            time: gix::date::Time::new(1_730_000_000, 0),
        },
        encoding: None,
        extra_headers: Vec::new(),
        message: "valid commit\n".into(),
    };
    let mut commit_buf = Vec::new();
    commit_obj.write_to(&mut commit_buf).unwrap();
    let commit_oid = repo
        .objects
        .write_buf(gix::objs::Kind::Commit, &commit_buf)
        .unwrap();

    let heads_dir = repo_dir.join("refs/heads");
    fs::create_dir_all(&heads_dir).unwrap();
    fs::write(heads_dir.join("main"), format!("{commit_oid}\n")).unwrap();
    fs::write(
        heads_dir.join(OsStr::from_bytes(b"bad\xffbranch")),
        format!("{commit_oid}\n"),
    )
    .unwrap();
    drop(repo);

    let published_view = Arc::new(std::sync::Mutex::new(None));
    let op_store = MockOpStoreService {
        initial_view: jj_server_common::op_store::View::default(),
        published_view: Arc::clone(&published_view),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(OpStoreServiceServer::new(op_store))
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    RecordingImportBackend,
                ),
            )
            .serve_with_incoming(incoming),
    );

    let report = GitImporter::new(GitImportOptions {
        git_dir: repo_dir,
        server_url: url,
        project_id: Some("proj".to_string()),
        repo_id: Some("repo".to_string()),
        create_repo: true,
    })
    .run()
    .await
    .expect("import with one non-UTF-8 ref must still import valid UTF-8 refs");

    assert_eq!(report.commits_imported, 1);
    assert_eq!(report.bookmarks_imported, 1);
    assert_eq!(report.skipped_non_utf8_refs, 1);
    let view = published_view
        .lock()
        .unwrap()
        .clone()
        .expect("view must be published");
    assert_eq!(
        view.local_bookmarks.keys().collect::<Vec<_>>(),
        vec!["main"]
    );
    assert_eq!(
        view.local_bookmarks["main"].adds[0].commit_id,
        commit_oid.as_bytes()
    );
}

#[tokio::test]
async fn collect_git_graph_verifies_tree_sha1_in_post_order_after_cycle_detection() {
    let dir = tempfile::tempdir().unwrap();

    let make_raw_entry = |mode: &[u8], name: &[u8], oid: gix::hash::ObjectId| -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(mode);
        out.push(b' ');
        out.extend_from_slice(name);
        out.push(0);
        out.extend_from_slice(oid.as_bytes());
        out
    };
    let write_commit_for_tree = |repo: &gix::Repository, tree_oid: gix::hash::ObjectId| {
        let commit_bytes = format!(
            "tree {tree_oid}\nauthor T <t@e> 1730000000 +0000\ncommitter T <t@e> 1730000000 +0000\n\nmsg\n"
        );
        let commit_oid = repo
            .objects
            .write_buf(gix::objs::Kind::Commit, commit_bytes.as_bytes())
            .unwrap();
        write_test_git_refs(
            repo,
            vec![(
                "refs/heads/main".try_into().unwrap(),
                gix::refs::Target::Object(commit_oid),
            )],
        )
        .unwrap();
    };

    // 1) Acyclic root tree whose raw bytes do not hash to `tree_oid` fails post-order SHA-1 check.
    let root_mismatch_dir = dir.path().join("root_tree_sha1_mismatch.git");
    let root_mismatch_repo = gix::init_bare(&root_mismatch_dir).unwrap();
    let blob_oid = root_mismatch_repo
        .objects
        .write_buf(gix::objs::Kind::Blob, b"hello\n")
        .unwrap();
    let raw_tree_body = make_raw_entry(b"100644", b"hello.txt", blob_oid);
    let actual_root_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &raw_tree_body)
            .unwrap();
    let fake_root_oid =
        gix::hash::ObjectId::from_hex(b"dddddddddddddddddddddddddddddddddddddddd").unwrap();
    assert_ne!(actual_root_oid, fake_root_oid);
    write_crafted_loose_object(&root_mismatch_dir, fake_root_oid, "tree", &raw_tree_body);
    write_commit_for_tree(&root_mismatch_repo, fake_root_oid);
    let ts_root_mismatch = root_mismatch_repo.into_sync();
    let err = match collect_git_graph(
        &ts_root_mismatch,
        &root_mismatch_dir,
        &root_mismatch_dir,
        false,
    )
    .await
    {
        Ok(_) => panic!("corrupt root tree with mismatched SHA-1 must fail collect_git_graph"),
        Err(err) => err,
    };
    let err_msg = err.to_string();
    assert!(
        err_msg.contains("Git tree SHA-1 mismatch")
            && err_msg.contains(&fake_root_oid.to_string())
            && err_msg.contains(&actual_root_oid.to_string()),
        "unexpected error for corrupt root tree: {err_msg}"
    );

    // 2) Valid root tree referencing a nested corrupt subtree fails with the subtree's SHA-1 mismatch.
    let sub_mismatch_dir = dir.path().join("sub_tree_sha1_mismatch.git");
    let sub_mismatch_repo = gix::init_bare(&sub_mismatch_dir).unwrap();
    let sub_blob_oid = sub_mismatch_repo
        .objects
        .write_buf(gix::objs::Kind::Blob, b"nested\n")
        .unwrap();
    let sub_body = make_raw_entry(b"100664", b"nested.txt", sub_blob_oid);
    let actual_sub_oid =
        gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &sub_body).unwrap();
    let fake_sub_oid =
        gix::hash::ObjectId::from_hex(b"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee").unwrap();
    assert_ne!(actual_sub_oid, fake_sub_oid);
    write_crafted_loose_object(&sub_mismatch_dir, fake_sub_oid, "tree", &sub_body);
    let valid_root_body = make_raw_entry(b"40000", b"sub", fake_sub_oid);
    let valid_root_oid = sub_mismatch_repo
        .objects
        .write_buf(gix::objs::Kind::Tree, &valid_root_body)
        .unwrap();
    write_commit_for_tree(&sub_mismatch_repo, valid_root_oid);
    let ts_sub_mismatch = sub_mismatch_repo.into_sync();
    let err = match collect_git_graph(
        &ts_sub_mismatch,
        &sub_mismatch_dir,
        &sub_mismatch_dir,
        false,
    )
    .await
    {
        Ok(_) => panic!("corrupt subtree with mismatched SHA-1 must fail collect_git_graph"),
        Err(err) => err,
    };
    let err_msg = err.to_string();
    assert!(
        err_msg.contains("Git tree SHA-1 mismatch")
            && err_msg.contains(&fake_sub_oid.to_string())
            && err_msg.contains(&actual_sub_oid.to_string()),
        "unexpected error for corrupt subtree: {err_msg}"
    );

    // 3) Cycle errors take precedence over post-order SHA-1 mismatches, even when an ancestor
    // tree also has a mismatched SHA-1.
    let self_cycle_dir = dir.path().join("self_cycle_precedence.git");
    let self_cycle_repo = gix::init_bare(&self_cycle_dir).unwrap();
    let self_oid =
        gix::hash::ObjectId::from_hex(b"cccccccccccccccccccccccccccccccccccccccc").unwrap();
    write_crafted_loose_tree(&self_cycle_dir, self_oid, "loop", self_oid);
    write_commit_for_tree(&self_cycle_repo, self_oid);
    let ts_self_cycle = self_cycle_repo.into_sync();
    let err = match collect_git_graph(&ts_self_cycle, &self_cycle_dir, &self_cycle_dir, false).await
    {
        Ok(_) => panic!("self-cyclic tree must fail collect_git_graph"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("Cycle detected in Git tree graph"),
        "expected cycle error before SHA-1 mismatch for self-cycle, got: {err}"
    );

    let nested_cycle_dir = dir.path().join("corrupt_parent_nested_cycle.git");
    let nested_cycle_repo = gix::init_bare(&nested_cycle_dir).unwrap();
    let bad_parent_oid =
        gix::hash::ObjectId::from_hex(b"9999999999999999999999999999999999999999").unwrap();
    let a_oid = gix::hash::ObjectId::from_hex(b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").unwrap();
    let b_oid = gix::hash::ObjectId::from_hex(b"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb").unwrap();
    write_crafted_loose_tree(&nested_cycle_dir, bad_parent_oid, "child", a_oid);
    write_crafted_loose_tree(&nested_cycle_dir, a_oid, "b", b_oid);
    write_crafted_loose_tree(&nested_cycle_dir, b_oid, "a", a_oid);
    write_commit_for_tree(&nested_cycle_repo, bad_parent_oid);
    let ts_nested_cycle = nested_cycle_repo.into_sync();
    let err = match collect_git_graph(
        &ts_nested_cycle,
        &nested_cycle_dir,
        &nested_cycle_dir,
        false,
    )
    .await
    {
        Ok(_) => panic!("corrupt parent pointing to cyclic subtree must fail collect_git_graph"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("Cycle detected in Git tree graph"),
        "expected cycle error before parent SHA-1 mismatch, got: {err}"
    );
}

#[tokio::test]
async fn collect_git_graph_groups_dag_shared_subtrees_by_bottom_up_height() {
    let dir = tempfile::tempdir().unwrap();
    let repo_dir = dir.path().join("dag_heights.git");
    let repo = gix::init_bare(&repo_dir).unwrap();

    let raw_entry = |mode: &[u8], name: &[u8], oid: gix::hash::ObjectId| -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(mode);
        b.push(b' ');
        b.extend_from_slice(name);
        b.push(0);
        b.extend_from_slice(oid.as_bytes());
        b
    };
    let write_tree = |entries: &[(&[u8], &[u8], gix::hash::ObjectId)]| -> gix::hash::ObjectId {
        let mut body = Vec::new();
        for (m, n, oid) in entries {
            body.extend_from_slice(&raw_entry(m, n, *oid));
        }
        repo.objects
            .write_buf(gix::objs::Kind::Tree, &body)
            .unwrap()
    };
    let empty_tree_oid = repo.objects.write_buf(gix::objs::Kind::Tree, &[]).unwrap();
    assert_eq!(empty_tree_oid.as_bytes(), EMPTY_TREE_ID_BYTES);

    let blob_a = repo
        .objects
        .write_buf(gix::objs::Kind::Blob, b"leaf a\n")
        .unwrap();
    let blob_b = repo
        .objects
        .write_buf(gix::objs::Kind::Blob, b"leaf b\n")
        .unwrap();

    // Leaf `L` (height 0): contains a blob and an empty subtree (empty subtree must not raise height).
    let leaf_l = write_tree(&[
        (b"100644", b"a.txt", blob_a),
        (b"40000", b"empty_sub", empty_tree_oid),
    ]);
    // Shared subtree `S` (height 1): contains `L`.
    let shared_s = write_tree(&[(b"40000", b"leaf", leaf_l)]);
    // Commit 1 places `S` at depth 2: `R1 -> p1 -> S -> L` (`p1=2, R1=3`).
    let p1 = write_tree(&[(b"40000", b"shared_p1", shared_s)]);
    let r1 = write_tree(&[(b"40000", b"dir", p1)]);

    // Commit 2 places the SAME `S` at depth 5: `R2 -> a -> b -> c -> d -> S -> L`
    // (`d=2, c=3, b=4, a=5, R2=6`) alongside a shallow leaf `L2` (`L2=0`).
    let leaf_l2 = write_tree(&[(b"100644", b"b.txt", blob_b)]);
    let d_tree = write_tree(&[(b"40000", b"shared_d", shared_s)]);
    let c_tree = write_tree(&[(b"40000", b"d", d_tree)]);
    let b_tree = write_tree(&[(b"40000", b"c", c_tree)]);
    let a_tree = write_tree(&[(b"40000", b"b", b_tree)]);
    let r2 = write_tree(&[(b"40000", b"a", a_tree), (b"40000", b"l2", leaf_l2)]);

    // Commit 3 is a `jj:trees` conflicted commit with 3 trees (`t_conf_a`, `t_conf_b`, empty)
    // and a distinct synthetic `.jjconflict` tree in the commit's `tree` header.
    let conf_a = write_tree(&[(b"100644", b"ca.txt", blob_a)]);
    let conf_b = write_tree(&[(b"100644", b"cb.txt", blob_b)]);
    let conf_synthetic = write_tree(&[(b"40000", b"side_a", conf_a)]);

    let write_commit = |tree: gix::hash::ObjectId,
                        parents: &[gix::hash::ObjectId],
                        extra: &[(&str, String)],
                        msg: &str| {
        let mut raw = format!("tree {tree}\n");
        for p in parents {
            raw.push_str(&format!("parent {p}\n"));
        }
        raw.push_str(
            "author Test <test@example.com> 1730000000 +0000\n\
             committer Test <test@example.com> 1730000000 +0000\n",
        );
        for (k, v) in extra {
            raw.push_str(&format!("{k} {v}\n"));
        }
        raw.push('\n');
        raw.push_str(msg);
        repo.objects
            .write_buf(gix::objs::Kind::Commit, raw.as_bytes())
            .unwrap()
    };

    let c1 = write_commit(r1, &[], &[], "c1\n");
    let c2 = write_commit(r2, &[c1], &[], "c2\n");
    let c3 = write_commit(
        conf_synthetic,
        &[c2],
        &[("jj:trees", format!("{conf_a} {conf_b} {empty_tree_oid}"))],
        "c3 conflict\n",
    );

    write_test_git_refs(
        &repo,
        vec![(
            "refs/heads/main".try_into().unwrap(),
            gix::refs::Target::Object(c3),
        )],
    )
    .unwrap();

    let ts_repo = repo.into_sync();
    let collected = collect_git_graph(&ts_repo, &repo_dir, &repo_dir, false)
        .await
        .expect("DAG with shared subtrees and jj:trees conflict must collect cleanly");

    assert_eq!(collected.topo_commits, vec![c1, c2, c3]);
    assert_eq!(collected.topo_trees_by_height.len(), 7);

    let wave_sets: Vec<HashSet<gix::hash::ObjectId>> = collected
        .topo_trees_by_height
        .iter()
        .map(|w| w.iter().copied().collect())
        .collect();
    assert_eq!(
        wave_sets[0],
        HashSet::from([leaf_l, leaf_l2, conf_a, conf_b])
    );
    assert_eq!(wave_sets[1], HashSet::from([shared_s, conf_synthetic]));
    assert_eq!(wave_sets[2], HashSet::from([p1, d_tree]));
    assert_eq!(wave_sets[3], HashSet::from([r1, c_tree]));
    assert_eq!(wave_sets[4], HashSet::from([b_tree]));
    assert_eq!(wave_sets[5], HashSet::from([a_tree]));
    assert_eq!(wave_sets[6], HashSet::from([r2]));

    // Every non-empty tree appears once across all waves, and EMPTY_TREE_ID_BYTES never appears.
    let mut tree_wave_idx = HashMap::new();
    for (h, wave) in collected.topo_trees_by_height.iter().enumerate() {
        for &oid in wave {
            assert_ne!(oid.as_bytes(), EMPTY_TREE_ID_BYTES);
            assert!(
                tree_wave_idx.insert(oid, h).is_none(),
                "tree {oid} appeared in multiple height waves"
            );
        }
    }
    assert_eq!(tree_wave_idx.len(), 13);

    // Verify bottom-up height invariant: every non-empty child subtree lives strictly below its
    // parent, and every wave `h > 0` tree has at least one child at `h - 1`.
    let repo = ts_repo.to_thread_local();
    for (&tree_oid, &height) in &tree_wave_idx {
        let obj = repo.find_object(tree_oid).unwrap();
        let raw_entries = jj_server_common::parse_raw_git_tree_bytes(&obj.data).unwrap();
        let mut max_child_height: Option<usize> = None;
        for entry in raw_entries {
            let (kind, _) = jj_server_common::classify_raw_git_mode(entry.mode).unwrap();
            if matches!(kind, jj_server_common::ParsedGitTreeMode::Tree)
                && *entry.oid != EMPTY_TREE_ID_BYTES
            {
                let child_oid = gix::hash::ObjectId::try_from(entry.oid.as_slice()).unwrap();
                let child_h = tree_wave_idx[&child_oid];
                assert!(
                    child_h < height,
                    "child {child_oid} (wave {child_h}) must precede parent {tree_oid} (wave {height})"
                );
                max_child_height = Some(max_child_height.map_or(child_h, |m| m.max(child_h)));
            }
        }
        assert_eq!(
            height,
            max_child_height.map_or(0, |m| m + 1),
            "tree {tree_oid} wave height mismatch"
        );
    }
}

#[test]
fn import_blob_and_symlink_batch_packers_enforce_limits_and_wire_size_parity() {
    use jj_server_common::backend::{BatchSymlinkItem, BatchWriteRequest};
    use prost::Message as _;

    assert_eq!(INLINE_BATCH_FILE_MAX_BYTES, 1024 * 1024);
    assert_eq!(IMPORT_WRITE_FILES_MAX_BYTES, 8 * 1024 * 1024);
    assert_eq!(IMPORT_BATCH_SYMLINK_MAX_BYTES, 8 * 1024 * 1024);
    assert_eq!(MAX_BATCH_REQUEST_ENCODED_BYTES, 56 * 1024 * 1024);

    let make_oid = |tag: u8| gix::hash::ObjectId::try_from([tag; 20].as_slice()).unwrap();

    // 1. BlobBatchPacker: eagerly flushes on max_files, splits on raw byte cap, handles 0-byte,
    //    exact-cap, and oversized singles.
    {
        let mut packer = BlobBatchPacker::new(3, 100);
        assert_eq!(packer.push(make_oid(1), 0), [None, None]);
        assert_eq!(packer.push(make_oid(2), 0), [None, None]);
        // Hitting `max_files = 3` flushes immediately without waiting for the next blob or finish().
        assert_eq!(
            packer.push(make_oid(3), 0),
            [None, Some(vec![make_oid(1), make_oid(2), make_oid(3)])]
        );

        let mut batches = vec![vec![make_oid(1), make_oid(2), make_oid(3)]];
        for (tag, sz) in [(4, 60), (5, 40), (6, 1), (7, 100)] {
            batches.extend(packer.push(make_oid(tag), sz).into_iter().flatten());
        }
        // Oversized single flushes prior accumulated batch and emits itself eagerly.
        assert_eq!(
            packer.push(make_oid(8), 120),
            [Some(vec![make_oid(7)]), Some(vec![make_oid(8)])]
        );
        batches.push(vec![make_oid(7)]);
        batches.push(vec![make_oid(8)]);
        assert_eq!(packer.finish(), None);

        assert_eq!(
            batches,
            vec![
                vec![make_oid(1), make_oid(2), make_oid(3)],
                vec![make_oid(4), make_oid(5)],
                vec![make_oid(6)],
                vec![make_oid(7)],
                vec![make_oid(8)],
            ]
        );
    }

    // 2. SymlinkBatchPacker: exact encoded-len parity (including empty `""` targets exercising the
    //    proto3 empty-string omission branch), count/byte caps, and oversized fallback.
    {
        let mut packer = SymlinkBatchPacker::new("proj-sym", 2, 20, 40, 200);
        let mut batches = Vec::new();
        for (tag, target) in [
            (1, ""),                // 0B -> exercises proto3 `target.is_empty()` branch (paired)
            (2, "aaaaaaaaaa"),      // 10B -> hits count cap 2 (raw 10B)
            (3, "bbbbbbbbbb"),      // 10B
            (4, "ccccccccccccccc"), // 15B -> 25B > 20B splits
            (5, &"d".repeat(30)),   // 30B > 20B, <= 40B -> solo batch, force_unary=false
            (6, &"e".repeat(45)),   // 45B > 40B -> solo batch, force_unary=true
            (7, ""),                // 0B -> solo empty target flushed via finish()
        ] {
            batches.extend(
                packer
                    .push(make_oid(tag), target.to_string())
                    .into_iter()
                    .flatten(),
            );
        }
        if let Some(b) = packer.finish() {
            batches.push(b);
        }
        assert_eq!(batches.len(), 6);
        assert_eq!(batches[0].entries.len(), 2);
        assert_eq!(batches[0].entries[0].1, "");
        assert!(!batches[0].force_unary);
        assert_eq!(batches[1].entries.len(), 1);
        assert_eq!(batches[2].entries.len(), 1);
        assert_eq!(batches[3].entries.len(), 1);
        assert!(!batches[3].force_unary);
        assert_eq!(batches[4].entries.len(), 1);
        assert!(batches[4].force_unary);
        assert_eq!(batches[5].entries.len(), 1);
        assert_eq!(batches[5].entries[0].1, "");
        assert!(!batches[5].force_unary);

        for batch in &batches {
            let req = BatchWriteRequest {
                project_id: "proj-sym".to_string(),
                symlinks: batch
                    .entries
                    .iter()
                    .map(|(oid, target)| BatchSymlinkItem {
                        target: target.clone(),
                        path: String::new(),
                        expected_symlink_id: Some(oid.as_bytes().to_vec()),
                    })
                    .collect(),
                ..Default::default()
            };
            assert_eq!(batch.encoded_bytes, req.encoded_len());
        }

        // Encoded-byte cap forces unary even when raw bytes stay under `server_max_raw_bytes`.
        let mut tight_packer = SymlinkBatchPacker::new("proj-sym", 4, 100, 100, 40);
        let emitted: Vec<_> = tight_packer
            .push(make_oid(9), "twenty-byte-symlink!".to_string())
            .into_iter()
            .flatten()
            .collect();
        assert_eq!(emitted.len(), 1);
        assert!(emitted[0].force_unary);
        let req = BatchWriteRequest {
            project_id: "proj-sym".to_string(),
            symlinks: vec![BatchSymlinkItem {
                target: "twenty-byte-symlink!".to_string(),
                path: String::new(),
                expected_symlink_id: Some(make_oid(9).as_bytes().to_vec()),
            }],
            ..Default::default()
        };
        assert_eq!(emitted[0].encoded_bytes, req.encoded_len());
        assert!(emitted[0].encoded_bytes > 40);
    }
}

#[test]
fn import_tree_and_commit_batch_packers_enforce_limits_and_wire_size_parity() {
    use jj_server_common::backend::{
        BatchTreeItem, BatchWriteRequest, File, TreeValue, tree_value,
    };
    use prost::Message as _;

    assert_eq!(IMPORT_BATCH_ENCODED_MAX_BYTES, 16 * 1024 * 1024);
    assert_eq!(IMPORT_BATCH_TREE_MAX_ENTRIES, 20_000);
    assert_eq!(IMPORT_BATCH_MAX_COMMITS, 200);
    const {
        assert!(IMPORT_BATCH_MAX_COMMITS <= jj_server_common::MAX_BATCH_OBJECTS);
    }
    assert_eq!(MAX_BATCH_REQUEST_ENCODED_BYTES, 56 * 1024 * 1024);

    let make_oid = |tag: u8| gix::hash::ObjectId::try_from([tag; 20].as_slice()).unwrap();

    // 1. TreeBatchPacker: count cap, entry cap, encoded-byte cap, single oversized tree (batch vs
    //    unary), and exact encoded-byte accounting.
    {
        let make_tree_item = |tag: u8, n_entries: usize, name_pad: usize| -> BatchTreeItem {
            let entries = (0..n_entries)
                .map(|i| TreeEntry {
                    name: format!("f{i:04}_{}", "x".repeat(name_pad)),
                    value: Some(TreeValue {
                        value: Some(tree_value::Value::File(File {
                            id: vec![tag; 20],
                            executable: false,
                            copy_id: Vec::new(),
                            size_bytes: None,
                        })),
                    }),
                    raw_git_mode: None,
                    raw_git_order: None,
                })
                .collect();
            BatchTreeItem {
                path: String::new(),
                entries,
                expected_tree_id: Some(vec![tag; 20]),
            }
        };

        let mut packer = TreeBatchPacker::new("proj-tree", 3, 5, 400, 900);
        let mut batches = Vec::new();
        let inputs = vec![
            (make_oid(1), make_tree_item(1, 2, 1)),   // 2 entries (~100B)
            (make_oid(2), make_tree_item(2, 2, 1)),   // +2=4 entries (~180B), fits with #1
            (make_oid(3), make_tree_item(3, 2, 1)),   // +2=6 > max_entries(5) -> flushes [1,2]
            (make_oid(4), make_tree_item(4, 7, 1)), // single > max_entries(5), <= 900B -> solo batch, force_unary=false
            (make_oid(5), make_tree_item(5, 1, 200)), // ~260B, fits alone
            (make_oid(6), make_tree_item(6, 1, 200)), // +260B > 400B -> flushes [5]
            (make_oid(7), make_tree_item(7, 1, 500)), // single > 400B, <= 900B -> solo batch, force_unary=false
            (make_oid(8), make_tree_item(8, 1, 950)), // single > 900B -> solo batch, force_unary=true
        ];
        for (oid, item) in inputs {
            batches.extend(packer.push(oid, item).into_iter().flatten());
        }
        if let Some(b) = packer.finish() {
            batches.push(b);
        }

        assert_eq!(batches.len(), 7);
        assert_eq!(batches[0].oids, vec![make_oid(1), make_oid(2)]);
        assert_eq!(batches[0].total_entries, 4);
        assert!(!batches[0].force_unary);

        assert_eq!(batches[1].oids, vec![make_oid(3)]);
        assert!(!batches[1].force_unary);

        assert_eq!(batches[2].oids, vec![make_oid(4)]);
        assert_eq!(batches[2].total_entries, 7);
        assert!(!batches[2].force_unary);

        assert_eq!(batches[3].oids, vec![make_oid(5)]);
        assert!(!batches[3].force_unary);

        assert_eq!(batches[4].oids, vec![make_oid(6)]);
        assert!(!batches[4].force_unary);

        assert_eq!(batches[5].oids, vec![make_oid(7)]);
        assert!(!batches[5].force_unary);

        assert_eq!(batches[6].oids, vec![make_oid(8)]);
        assert!(batches[6].force_unary);

        for batch in &batches {
            let req = BatchWriteRequest {
                project_id: "proj-tree".to_string(),
                trees: batch.items.clone(),
                ..Default::default()
            };
            assert_eq!(batch.encoded_bytes, req.encoded_len());
        }

        // Directly exercise the `max_trees` count cap and eager `[None, Some(batch)]` flush.
        let mut count_packer = TreeBatchPacker::new("proj-tree", 3, 10, 2000, 4000);
        let [p1, f1] = count_packer.push(make_oid(11), make_tree_item(11, 1, 1));
        assert!(p1.is_none() && f1.is_none());
        let [p2, f2] = count_packer.push(make_oid(12), make_tree_item(12, 1, 1));
        assert!(p2.is_none() && f2.is_none());
        let [p3, f3] = count_packer.push(make_oid(13), make_tree_item(13, 1, 1));
        assert!(p3.is_none());
        let flushed = f3.expect("3rd tree must eagerly flush at max_trees = 3");
        assert_eq!(flushed.oids, vec![make_oid(11), make_oid(12), make_oid(13)]);
        assert_eq!(flushed.total_entries, 3);
        assert!(!flushed.force_unary);
        let req = BatchWriteRequest {
            project_id: "proj-tree".to_string(),
            trees: flushed.items,
            ..Default::default()
        };
        assert_eq!(flushed.encoded_bytes, req.encoded_len());
        assert!(count_packer.finish().is_none());
    }

    // 2. CommitBatchPacker: preserves strict sequential order across count, byte, oversized-batch,
    //    and oversized-unary boundaries with exact encoded-len parity.
    {
        let make_commit = |tag: u8, payload_len: usize| Commit {
            commit_id: vec![tag; 20],
            change_id: vec![tag; 16],
            parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
            root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
            description: "m".repeat(payload_len),
            raw_git_commit: vec![b'a'; payload_len],
            ..Default::default()
        };

        let mut packer = CommitBatchPacker::new("proj-commit", 2, 300, 700);
        let mut batches = Vec::new();
        let expected_order = vec![
            make_oid(1),
            make_oid(2),
            make_oid(3),
            make_oid(4),
            make_oid(5),
        ];
        let [p1, f1] = packer.push(make_oid(1), make_commit(1, 10));
        assert!(p1.is_none() && f1.is_none());
        let [p2, f2] = packer.push(make_oid(2), make_commit(2, 10));
        assert!(p2.is_none());
        batches.push(f2.expect("2nd commit must eagerly flush at max_commits = 2"));
        for (oid, payload) in [
            (make_oid(3), 10),  // small
            (make_oid(4), 200), // single ~480B > 300B, <= 700B -> flushes [3], then solo [4] force_unary=false
            (make_oid(5), 400), // single ~880B > 700B -> solo [5] force_unary=true
        ] {
            batches.extend(
                packer
                    .push(oid, make_commit(oid.as_bytes()[0], payload))
                    .into_iter()
                    .flatten(),
            );
        }
        if let Some(b) = packer.finish() {
            batches.push(b);
        }

        assert_eq!(batches.len(), 4);
        assert_eq!(batches[0].oids, vec![make_oid(1), make_oid(2)]);
        assert!(!batches[0].force_unary);
        assert_eq!(batches[1].oids, vec![make_oid(3)]);
        assert!(!batches[1].force_unary);
        assert_eq!(batches[2].oids, vec![make_oid(4)]);
        assert!(!batches[2].force_unary);
        assert_eq!(batches[3].oids, vec![make_oid(5)]);
        assert!(batches[3].force_unary);

        let flattened: Vec<_> = batches
            .iter()
            .flat_map(|b| b.oids.iter().copied())
            .collect();
        assert_eq!(flattened, expected_order);

        for batch in &batches {
            let req = BatchWriteRequest {
                project_id: "proj-commit".to_string(),
                commits: batch.items.clone(),
                ..Default::default()
            };
            assert_eq!(batch.encoded_bytes, req.encoded_len());
        }

        // Directly exercise the accumulated `max_batch_encoded_bytes` split branch: each commit
        // fits alone under 300 B, but two together exceed 300 B and split via `[Some(first), None]`.
        let mut byte_split_packer = CommitBatchPacker::new("proj-commit", 3, 300, 700);
        let [p1, f1] = byte_split_packer.push(make_oid(21), make_commit(21, 50));
        assert!(p1.is_none() && f1.is_none());
        let [p2, f2] = byte_split_packer.push(make_oid(22), make_commit(22, 50));
        let first =
            p2.expect("2nd commit exceeding accumulated max_batch_encoded_bytes must split");
        assert!(f2.is_none());
        assert_eq!(first.oids, vec![make_oid(21)]);
        assert!(!first.force_unary);
        assert!(first.encoded_bytes <= 300);
        let second = byte_split_packer
            .finish()
            .expect("2nd commit must remain buffered until finish()");
        assert_eq!(second.oids, vec![make_oid(22)]);
        assert!(!second.force_unary);
        assert!(second.encoded_bytes <= 300);
        for batch in [first, second] {
            let req = BatchWriteRequest {
                project_id: "proj-commit".to_string(),
                commits: batch.items,
                ..Default::default()
            };
            assert_eq!(batch.encoded_bytes, req.encoded_len());
        }

        // Verify CommitBatchPacker flushes at IMPORT_BATCH_MAX_COMMITS (200) under production caps.
        let mut prod_packer = CommitBatchPacker::new(
            "proj-commit",
            IMPORT_BATCH_MAX_COMMITS.min(jj_server_common::MAX_BATCH_OBJECTS),
            IMPORT_BATCH_ENCODED_MAX_BYTES,
            MAX_BATCH_REQUEST_ENCODED_BYTES,
        );
        let total_commits = IMPORT_BATCH_MAX_COMMITS + 5;
        let mut prod_expected_order = Vec::with_capacity(total_commits);
        let mut prod_batches = Vec::new();
        for idx in 0..total_commits {
            let mut oid_bytes = [0u8; 20];
            oid_bytes[..8].copy_from_slice(&(idx as u64).to_be_bytes());
            let oid = gix::hash::ObjectId::try_from(oid_bytes.as_slice()).unwrap();
            prod_expected_order.push(oid);
            let commit = Commit {
                commit_id: oid_bytes.to_vec(),
                change_id: oid_bytes[..16].to_vec(),
                parent_commit_ids: vec![ROOT_COMMIT_ID_BYTES.to_vec()],
                root_tree_id: vec![EMPTY_TREE_ID_BYTES.to_vec()],
                description: format!("commit {idx}\n"),
                raw_git_commit: format!("raw {idx}\n").into_bytes(),
                ..Default::default()
            };
            prod_batches.extend(prod_packer.push(oid, commit).into_iter().flatten());
        }
        if let Some(b) = prod_packer.finish() {
            prod_batches.push(b);
        }
        assert_eq!(prod_batches.len(), 2);
        assert_eq!(prod_batches[0].oids.len(), IMPORT_BATCH_MAX_COMMITS);
        assert!(!prod_batches[0].force_unary);
        assert_eq!(prod_batches[1].oids.len(), 5);
        assert!(!prod_batches[1].force_unary);
        let prod_flattened: Vec<_> = prod_batches
            .iter()
            .flat_map(|b| b.oids.iter().copied())
            .collect();
        assert_eq!(prod_flattened, prod_expected_order);
        for batch in &prod_batches {
            let req = BatchWriteRequest {
                project_id: "proj-commit".to_string(),
                commits: batch.items.clone(),
                ..Default::default()
            };
            assert_eq!(batch.encoded_bytes, req.encoded_len());
        }
    }
}

#[test]
fn verify_oid_list_rejects_length_and_digest_mismatches() {
    let oid_a = gix::hash::ObjectId::try_from([0x11; 20].as_slice()).unwrap();
    let oid_b = gix::hash::ObjectId::try_from([0x22; 20].as_slice()).unwrap();
    let oid_c = gix::hash::ObjectId::try_from([0x33; 20].as_slice()).unwrap();

    verify_oid_list(
        "WriteFiles",
        "file_ids",
        &[oid_a.as_bytes().to_vec(), oid_b.as_bytes().to_vec()],
        &[oid_a, oid_b],
    )
    .expect("matching 1:1 list must succeed");

    let len_err = verify_oid_list(
        "WriteFiles",
        "file_ids",
        &[oid_a.as_bytes().to_vec()],
        &[oid_a, oid_b],
    )
    .expect_err("truncated response list must fail");
    assert!(len_err.to_string().contains("returned 1 file_ids for 2"));

    let digest_err = verify_oid_list(
        "BatchWrite",
        "symlink_ids",
        &[oid_a.as_bytes().to_vec(), oid_c.as_bytes().to_vec()],
        &[oid_a, oid_b],
    )
    .expect_err("mismatched digest must fail");
    assert!(
        digest_err
            .to_string()
            .contains("symlink_ids[1] SHA-1 mismatch")
    );
}

#[test]
fn verify_batch_write_response_rejects_unexpected_fields_and_publish() {
    use jj_server_common::backend::BatchWriteResponse;

    let oid_a = gix::hash::ObjectId::try_from([0x11; 20].as_slice()).unwrap();
    let oid_b = gix::hash::ObjectId::try_from([0x22; 20].as_slice()).unwrap();

    // Exact tree-only and commit-only responses pass.
    verify_batch_write_response(
        &BatchWriteResponse {
            tree_ids: vec![oid_a.as_bytes().to_vec()],
            ..Default::default()
        },
        &[],
        &[oid_a],
        &[],
    )
    .expect("matching tree-only BatchWriteResponse must succeed");
    verify_batch_write_response(
        &BatchWriteResponse {
            commit_ids: vec![oid_b.as_bytes().to_vec()],
            ..Default::default()
        },
        &[],
        &[],
        &[oid_b],
    )
    .expect("matching commit-only BatchWriteResponse must succeed");

    // Unexpected sibling fields or `publish` payload must be rejected.
    let err_files = verify_batch_write_response(
        &BatchWriteResponse {
            file_ids: vec![oid_b.as_bytes().to_vec()],
            tree_ids: vec![oid_a.as_bytes().to_vec()],
            ..Default::default()
        },
        &[],
        &[oid_a],
        &[],
    )
    .expect_err("unexpected file_ids on tree batch must fail");
    assert!(err_files.to_string().contains("returned 1 file_ids for 0"));

    let err_syms = verify_batch_write_response(
        &BatchWriteResponse {
            symlink_ids: vec![oid_b.as_bytes().to_vec()],
            tree_ids: vec![oid_a.as_bytes().to_vec()],
            ..Default::default()
        },
        &[],
        &[oid_a],
        &[],
    )
    .expect_err("unexpected symlink_ids on tree batch must fail");
    assert!(
        err_syms
            .to_string()
            .contains("returned 1 symlink_ids for 0")
    );

    let err_trees = verify_batch_write_response(
        &BatchWriteResponse {
            tree_ids: vec![oid_a.as_bytes().to_vec()],
            commit_ids: vec![oid_b.as_bytes().to_vec()],
            ..Default::default()
        },
        &[],
        &[],
        &[oid_b],
    )
    .expect_err("unexpected tree_ids on commit batch must fail");
    assert!(err_trees.to_string().contains("returned 1 tree_ids for 0"));

    let err_commits = verify_batch_write_response(
        &BatchWriteResponse {
            tree_ids: vec![oid_a.as_bytes().to_vec()],
            commit_ids: vec![oid_b.as_bytes().to_vec()],
            ..Default::default()
        },
        &[],
        &[oid_a],
        &[],
    )
    .expect_err("unexpected commit_ids on tree batch must fail");
    assert!(
        err_commits
            .to_string()
            .contains("returned 1 commit_ids for 0")
    );

    let err_publish = verify_batch_write_response(
        &BatchWriteResponse {
            commit_ids: vec![oid_b.as_bytes().to_vec()],
            publish: Some(PublishOperationResponse::default()),
            ..Default::default()
        },
        &[],
        &[],
        &[oid_b],
    )
    .expect_err("unexpected publish payload must fail");
    assert!(
        err_publish
            .to_string()
            .contains("unexpected publish payload")
    );
}

#[derive(Clone, Copy, Default)]
struct StrictOrderServerMode {
    write_files_unimplemented: bool,
    write_file_stream_unimplemented: bool,
    batch_write_unimplemented: bool,
    fail_write_files_resource_exhausted: bool,
    fail_batch_write_resource_exhausted: bool,
    fail_batch_write_trees_resource_exhausted: bool,
    fail_batch_write_commits_resource_exhausted: bool,
    corrupt_write_files_response: bool,
    corrupt_batch_write_symlink_response: bool,
    corrupt_batch_write_tree_response: bool,
    corrupt_batch_write_commit_response: bool,
}

#[derive(Default)]
struct StrictOrderStoredObjects {
    files: HashSet<Vec<u8>>,
    symlinks: HashSet<Vec<u8>>,
    trees: HashSet<Vec<u8>>,
    commits: HashSet<Vec<u8>>,
}

#[derive(Default)]
struct StrictOrderRpcCounts {
    write_files: std::sync::atomic::AtomicUsize,
    write_file_stream: std::sync::atomic::AtomicUsize,
    write_file: std::sync::atomic::AtomicUsize,
    batch_write_symlinks: std::sync::atomic::AtomicUsize,
    batch_write_trees: std::sync::atomic::AtomicUsize,
    batch_write_commits: std::sync::atomic::AtomicUsize,
    max_commits_in_batch: std::sync::atomic::AtomicUsize,
    write_symlink: std::sync::atomic::AtomicUsize,
    write_tree: std::sync::atomic::AtomicUsize,
    write_commit: std::sync::atomic::AtomicUsize,
}

struct StrictOrderMockBackend {
    mode: StrictOrderServerMode,
    stored: Arc<std::sync::Mutex<StrictOrderStoredObjects>>,
    counts: Arc<StrictOrderRpcCounts>,
}

impl StrictOrderMockBackend {
    fn verify_tree_deps(
        stored: &StrictOrderStoredObjects,
        entries: &[TreeEntry],
    ) -> Result<(), Status> {
        use jj_server_common::backend::tree_value;

        for entry in entries {
            match entry.value.as_ref().and_then(|v| v.value.as_ref()) {
                Some(tree_value::Value::File(f)) => {
                    if !stored.files.contains(&f.id) {
                        return Err(Status::failed_precondition(format!(
                            "missing blob dependency {}",
                            hex::encode(&f.id)
                        )));
                    }
                }
                Some(tree_value::Value::SymlinkId(sid)) => {
                    if !stored.symlinks.contains(sid) {
                        return Err(Status::failed_precondition(format!(
                            "missing symlink dependency {}",
                            hex::encode(sid)
                        )));
                    }
                }
                Some(tree_value::Value::TreeId(tid)) => {
                    if tid.as_slice() != EMPTY_TREE_ID_BYTES && !stored.trees.contains(tid) {
                        return Err(Status::failed_precondition(format!(
                            "missing child tree dependency {}",
                            hex::encode(tid)
                        )));
                    }
                }
                Some(tree_value::Value::GitSubmoduleId(_)) => {}
                other => {
                    return Err(Status::invalid_argument(format!(
                        "unexpected tree entry value: {other:?}"
                    )));
                }
            }
        }
        Ok(())
    }

    fn verify_commit_deps(
        stored: &StrictOrderStoredObjects,
        in_batch_commits: &HashSet<Vec<u8>>,
        commit: &Commit,
    ) -> Result<(), Status> {
        for tid in &commit.root_tree_id {
            if tid.as_slice() != EMPTY_TREE_ID_BYTES && !stored.trees.contains(tid) {
                return Err(Status::failed_precondition(format!(
                    "missing commit root tree {}",
                    hex::encode(tid)
                )));
            }
        }
        for pid in &commit.parent_commit_ids {
            if pid.as_slice() != ROOT_COMMIT_ID_BYTES
                && !stored.commits.contains(pid)
                && !in_batch_commits.contains(pid)
            {
                return Err(Status::failed_precondition(format!(
                    "missing parent commit {}",
                    hex::encode(pid)
                )));
            }
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl jj_server_common::backend::backend_service_server::BackendService for StrictOrderMockBackend {
    type ReadFileStream = futures::stream::Iter<
        std::vec::IntoIter<Result<jj_server_common::backend::ReadFileResponse, Status>>,
    >;

    async fn register_project(
        &self,
        _request: Request<jj_server_common::backend::RegisterProjectRequest>,
    ) -> Result<Response<jj_server_common::backend::RegisterProjectResponse>, Status> {
        Err(Status::unimplemented("register_project"))
    }

    async fn register_repository(
        &self,
        request: Request<RegisterRepositoryRequest>,
    ) -> Result<Response<jj_server_common::backend::RegisterRepositoryResponse>, Status> {
        let req = request.into_inner();
        Ok(Response::new(
            jj_server_common::backend::RegisterRepositoryResponse {
                repo_id: req.repo_id.unwrap_or_else(|| "repo".to_string()),
                project_id: req.project_id,
            },
        ))
    }

    async fn delete_repository(
        &self,
        _request: Request<jj_server_common::backend::DeleteRepositoryRequest>,
    ) -> Result<Response<jj_server_common::backend::DeleteRepositoryResponse>, Status> {
        Err(Status::unimplemented("delete_repository"))
    }

    async fn read_commit(
        &self,
        _request: Request<ReadCommitRequest>,
    ) -> Result<Response<jj_server_common::backend::ReadCommitResponse>, Status> {
        Err(Status::not_found("not found"))
    }

    async fn write_commit(
        &self,
        request: Request<WriteCommitRequest>,
    ) -> Result<Response<jj_server_common::backend::WriteCommitResponse>, Status> {
        self.counts.write_commit.fetch_add(1, Ordering::SeqCst);
        let commit = request
            .into_inner()
            .commit
            .ok_or_else(|| Status::invalid_argument("missing commit"))?;
        let oid = gix::objs::compute_hash(
            gix::hash::Kind::Sha1,
            gix::objs::Kind::Commit,
            &commit.raw_git_commit,
        )
        .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let cid = oid.as_bytes().to_vec();
        if commit.commit_id != cid {
            return Err(Status::invalid_argument("commit_id mismatch"));
        }
        let mut stored = self.stored.lock().unwrap();
        Self::verify_commit_deps(&stored, &HashSet::new(), &commit)?;
        stored.commits.insert(cid.clone());
        Ok(Response::new(
            jj_server_common::backend::WriteCommitResponse { commit_id: cid },
        ))
    }

    async fn list_commits(
        &self,
        _request: Request<jj_server_common::backend::ListCommitsRequest>,
    ) -> Result<Response<jj_server_common::backend::ListCommitsResponse>, Status> {
        Err(Status::unimplemented("list_commits"))
    }

    async fn resolve_commit_prefix(
        &self,
        _request: Request<jj_server_common::backend::ResolveCommitPrefixRequest>,
    ) -> Result<Response<jj_server_common::backend::ResolveCommitPrefixResponse>, Status> {
        Err(Status::unimplemented("resolve_commit_prefix"))
    }

    async fn resolve_change_prefix(
        &self,
        _request: Request<jj_server_common::backend::ResolveChangePrefixRequest>,
    ) -> Result<Response<jj_server_common::backend::ResolveChangePrefixResponse>, Status> {
        Err(Status::unimplemented("resolve_change_prefix"))
    }

    async fn read_tree(
        &self,
        _request: Request<ReadTreeRequest>,
    ) -> Result<Response<jj_server_common::backend::ReadTreeResponse>, Status> {
        Err(Status::unimplemented("read_tree"))
    }

    async fn write_tree(
        &self,
        request: Request<WriteTreeRequest>,
    ) -> Result<Response<jj_server_common::backend::WriteTreeResponse>, Status> {
        self.counts.write_tree.fetch_add(1, Ordering::SeqCst);
        let req = request.into_inner();
        let serialized = jj_server_common::validate_and_serialize_git_tree_bytes(&req.entries)
            .map_err(Status::invalid_argument)?;
        let tid =
            gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &serialized)
                .map_err(|e| Status::invalid_argument(e.to_string()))?
                .as_bytes()
                .to_vec();
        let mut stored = self.stored.lock().unwrap();
        Self::verify_tree_deps(&stored, &req.entries)?;
        stored.trees.insert(tid.clone());
        Ok(Response::new(
            jj_server_common::backend::WriteTreeResponse { tree_id: tid },
        ))
    }

    async fn read_file(
        &self,
        _request: Request<ReadFileRequest>,
    ) -> Result<Response<Self::ReadFileStream>, Status> {
        Err(Status::unimplemented("read_file"))
    }

    async fn write_file(
        &self,
        request: Request<WriteFileRequest>,
    ) -> Result<Response<jj_server_common::backend::WriteFileResponse>, Status> {
        self.counts.write_file.fetch_add(1, Ordering::SeqCst);
        let content = request.into_inner().content;
        let fid = gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &content)
            .map_err(|e| Status::invalid_argument(e.to_string()))?
            .as_bytes()
            .to_vec();
        self.stored.lock().unwrap().files.insert(fid.clone());
        Ok(Response::new(
            jj_server_common::backend::WriteFileResponse { file_id: fid },
        ))
    }

    async fn write_file_stream(
        &self,
        request: Request<tonic::Streaming<WriteFileChunk>>,
    ) -> Result<Response<jj_server_common::backend::WriteFileResponse>, Status> {
        use futures::StreamExt as _;

        self.counts.write_file_stream.fetch_add(1, Ordering::SeqCst);
        if self.mode.write_file_stream_unimplemented {
            return Err(Status::unimplemented("write_file_stream disabled"));
        }
        let mut stream = request.into_inner();
        let mut buf = Vec::new();
        let mut expected = None;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            if expected.is_none() {
                expected = chunk.expected_file_id;
            }
            buf.extend_from_slice(&chunk.chunk);
        }
        let fid = gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Blob, &buf)
            .map_err(|e| Status::invalid_argument(e.to_string()))?
            .as_bytes()
            .to_vec();
        if let Some(exp) = expected
            && exp != fid
        {
            return Err(Status::invalid_argument("expected_file_id mismatch"));
        }
        self.stored.lock().unwrap().files.insert(fid.clone());
        Ok(Response::new(
            jj_server_common::backend::WriteFileResponse { file_id: fid },
        ))
    }

    async fn read_symlink(
        &self,
        _request: Request<ReadSymlinkRequest>,
    ) -> Result<Response<jj_server_common::backend::ReadSymlinkResponse>, Status> {
        Err(Status::unimplemented("read_symlink"))
    }

    async fn write_symlink(
        &self,
        request: Request<WriteSymlinkRequest>,
    ) -> Result<Response<jj_server_common::backend::WriteSymlinkResponse>, Status> {
        self.counts.write_symlink.fetch_add(1, Ordering::SeqCst);
        let target = request.into_inner().target;
        let sid = gix::objs::compute_hash(
            gix::hash::Kind::Sha1,
            gix::objs::Kind::Blob,
            target.as_bytes(),
        )
        .map_err(|e| Status::invalid_argument(e.to_string()))?
        .as_bytes()
        .to_vec();
        self.stored.lock().unwrap().symlinks.insert(sid.clone());
        Ok(Response::new(
            jj_server_common::backend::WriteSymlinkResponse { symlink_id: sid },
        ))
    }

    async fn write_files(
        &self,
        request: Request<jj_server_common::backend::WriteFilesRequest>,
    ) -> Result<Response<jj_server_common::backend::WriteFilesResponse>, Status> {
        self.counts.write_files.fetch_add(1, Ordering::SeqCst);
        if self.mode.fail_write_files_resource_exhausted {
            return Err(Status::resource_exhausted("injected quota failure"));
        }
        if self.mode.write_files_unimplemented {
            return Err(Status::unimplemented("write_files disabled"));
        }
        let req = request.into_inner();
        let mut file_ids = Vec::with_capacity(req.files.len());
        let mut stored = self.stored.lock().unwrap();
        for item in req.files {
            let fid = gix::objs::compute_hash(
                gix::hash::Kind::Sha1,
                gix::objs::Kind::Blob,
                &item.content,
            )
            .map_err(|e| Status::invalid_argument(e.to_string()))?
            .as_bytes()
            .to_vec();
            let exp = item
                .expected_file_id
                .ok_or_else(|| Status::invalid_argument("expected_file_id must be set"))?;
            if exp != fid {
                return Err(Status::invalid_argument("expected_file_id mismatch"));
            }
            stored.files.insert(fid.clone());
            file_ids.push(fid);
        }
        if self.mode.corrupt_write_files_response
            && let Some(first) = file_ids.first_mut()
            && let Some(byte) = first.first_mut()
        {
            *byte ^= 0xff;
        }
        Ok(Response::new(
            jj_server_common::backend::WriteFilesResponse { file_ids },
        ))
    }

    async fn batch_write(
        &self,
        request: Request<jj_server_common::backend::BatchWriteRequest>,
    ) -> Result<Response<jj_server_common::backend::BatchWriteResponse>, Status> {
        let req = request.into_inner();
        if !req.files.is_empty() || req.publish.is_some() {
            return Err(Status::invalid_argument(
                "unexpected files or publish in importer BatchWrite",
            ));
        }
        let non_empty_kinds = usize::from(!req.symlinks.is_empty())
            + usize::from(!req.trees.is_empty())
            + usize::from(!req.commits.is_empty());
        if non_empty_kinds > 1 {
            return Err(Status::invalid_argument(
                "importer BatchWrite must send one object kind per request",
            ));
        }
        if !req.symlinks.is_empty() {
            self.counts
                .batch_write_symlinks
                .fetch_add(1, Ordering::SeqCst);
        }
        if !req.trees.is_empty() {
            self.counts.batch_write_trees.fetch_add(1, Ordering::SeqCst);
        }
        if !req.commits.is_empty() {
            self.counts
                .batch_write_commits
                .fetch_add(1, Ordering::SeqCst);
            self.counts
                .max_commits_in_batch
                .fetch_max(req.commits.len(), Ordering::SeqCst);
        }
        if self.mode.fail_batch_write_resource_exhausted
            || (self.mode.fail_batch_write_trees_resource_exhausted && !req.trees.is_empty())
            || (self.mode.fail_batch_write_commits_resource_exhausted && !req.commits.is_empty())
        {
            return Err(Status::resource_exhausted("injected batch quota failure"));
        }
        if self.mode.batch_write_unimplemented {
            return Err(Status::unimplemented("batch_write disabled"));
        }

        let mut stored = self.stored.lock().unwrap();
        let mut symlink_ids = Vec::with_capacity(req.symlinks.len());
        for item in req.symlinks {
            let sid = gix::objs::compute_hash(
                gix::hash::Kind::Sha1,
                gix::objs::Kind::Blob,
                item.target.as_bytes(),
            )
            .map_err(|e| Status::invalid_argument(e.to_string()))?
            .as_bytes()
            .to_vec();
            let exp = item
                .expected_symlink_id
                .ok_or_else(|| Status::invalid_argument("expected_symlink_id must be set"))?;
            if exp != sid {
                return Err(Status::invalid_argument("expected_symlink_id mismatch"));
            }
            stored.symlinks.insert(sid.clone());
            symlink_ids.push(sid);
        }
        if self.mode.corrupt_batch_write_symlink_response {
            symlink_ids.pop();
        }

        // Strictly validate EVERY tree against previously persisted trees (no in-batch
        // parent-child dependency is allowed within a single bottom-up height wave!).
        let mut tree_ids = Vec::with_capacity(req.trees.len());
        for item in &req.trees {
            Self::verify_tree_deps(&stored, &item.entries)?;
            let serialized = jj_server_common::validate_and_serialize_git_tree_bytes(&item.entries)
                .map_err(Status::invalid_argument)?;
            let tid =
                gix::objs::compute_hash(gix::hash::Kind::Sha1, gix::objs::Kind::Tree, &serialized)
                    .map_err(|e| Status::invalid_argument(e.to_string()))?
                    .as_bytes()
                    .to_vec();
            let exp = item
                .expected_tree_id
                .as_ref()
                .ok_or_else(|| Status::invalid_argument("expected_tree_id must be set"))?;
            if exp != &tid {
                return Err(Status::invalid_argument("expected_tree_id mismatch"));
            }
            tree_ids.push(tid);
        }
        for tid in &tree_ids {
            stored.trees.insert(tid.clone());
        }
        if self.mode.corrupt_batch_write_tree_response
            && let Some(first) = tree_ids.first_mut()
            && let Some(byte) = first.first_mut()
        {
            *byte ^= 0xff;
        }

        let mut commit_ids = Vec::with_capacity(req.commits.len());
        let mut in_batch_commits = HashSet::new();
        for item in req.commits {
            let commit = item
                .commit
                .ok_or_else(|| Status::invalid_argument("missing commit"))?;
            let cid = gix::objs::compute_hash(
                gix::hash::Kind::Sha1,
                gix::objs::Kind::Commit,
                &commit.raw_git_commit,
            )
            .map_err(|e| Status::invalid_argument(e.to_string()))?
            .as_bytes()
            .to_vec();
            if commit.commit_id != cid {
                return Err(Status::invalid_argument("commit_id mismatch"));
            }
            Self::verify_commit_deps(&stored, &in_batch_commits, &commit)?;
            in_batch_commits.insert(cid.clone());
            commit_ids.push(cid);
        }
        for cid in &commit_ids {
            stored.commits.insert(cid.clone());
        }
        if self.mode.corrupt_batch_write_commit_response {
            commit_ids.pop();
        }

        Ok(Response::new(
            jj_server_common::backend::BatchWriteResponse {
                file_ids: Vec::new(),
                symlink_ids,
                tree_ids,
                commit_ids,
                publish: None,
            },
        ))
    }
}

struct StrictOrderImportOutcome {
    result: Result<crate::git_bridge::GitImportReport, Box<dyn std::error::Error + Send + Sync>>,
    stored: Arc<std::sync::Mutex<StrictOrderStoredObjects>>,
    counts: Arc<StrictOrderRpcCounts>,
    published_view: Arc<std::sync::Mutex<Option<jj_server_common::op_store::View>>>,
}

async fn run_strict_order_import(
    repo_dir: std::path::PathBuf,
    mode: StrictOrderServerMode,
    batch_enabled: bool,
) -> StrictOrderImportOutcome {
    let stored = Arc::new(std::sync::Mutex::new(StrictOrderStoredObjects::default()));
    let counts = Arc::new(StrictOrderRpcCounts::default());
    let backend = StrictOrderMockBackend {
        mode,
        stored: Arc::clone(&stored),
        counts: Arc::clone(&counts),
    };
    let published_view = Arc::new(std::sync::Mutex::new(None));
    let op_store = MockOpStoreService {
        initial_view: jj_server_common::op_store::View::default(),
        published_view: Arc::clone(&published_view),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let incoming = futures::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(OpStoreServiceServer::new(op_store))
            .add_service(
                jj_server_common::backend::backend_service_server::BackendServiceServer::new(
                    backend,
                ),
            )
            .serve_with_incoming(incoming),
    );
    let result = GitImporter::new(GitImportOptions {
        git_dir: repo_dir,
        server_url: url,
        project_id: Some("proj-batch".to_string()),
        repo_id: Some("repo-batch".to_string()),
        create_repo: true,
    })
    .run_with_batch_enabled(batch_enabled)
    .await;
    StrictOrderImportOutcome {
        result,
        stored,
        counts,
        published_view,
    }
}

/// Builds a bare Git repo exercising DAG-shared subtrees (depth 2 vs depth 5), mixed small
/// (0B, small, exact 1 MiB) and large (1 MiB + 1024) blobs, symlinks, submodule, legacy
/// `100664` + `treeNotSorted` tree, and a `jj:trees` conflicted commit.
fn build_mixed_batched_test_repo(repo_dir: &Path) {
    let repo = gix::init_bare(repo_dir).unwrap();

    let raw_entry = |mode: &[u8], name: &[u8], oid: gix::hash::ObjectId| -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(mode);
        b.push(b' ');
        b.extend_from_slice(name);
        b.push(0);
        b.extend_from_slice(oid.as_bytes());
        b
    };
    let write_tree = |entries: &[(&[u8], &[u8], gix::hash::ObjectId)]| -> gix::hash::ObjectId {
        let mut body = Vec::new();
        for (m, n, oid) in entries {
            body.extend_from_slice(&raw_entry(m, n, *oid));
        }
        repo.objects
            .write_buf(gix::objs::Kind::Tree, &body)
            .unwrap()
    };

    let blob_empty = repo.objects.write_buf(gix::objs::Kind::Blob, b"").unwrap();
    let blob_small = repo
        .objects
        .write_buf(gix::objs::Kind::Blob, b"hello batched import\n")
        .unwrap();
    let exact_1mib = vec![0x5au8; INLINE_BATCH_FILE_MAX_BYTES];
    let blob_1mib = repo
        .objects
        .write_buf(gix::objs::Kind::Blob, &exact_1mib)
        .unwrap();
    let over_1mib = vec![0xa5u8; INLINE_BATCH_FILE_MAX_BYTES + 1024];
    let blob_large = repo
        .objects
        .write_buf(gix::objs::Kind::Blob, &over_1mib)
        .unwrap();
    let sym_1 = repo
        .objects
        .write_buf(gix::objs::Kind::Blob, b"../small.txt")
        .unwrap();
    let sym_2 = repo
        .objects
        .write_buf(gix::objs::Kind::Blob, b"empty.txt")
        .unwrap();
    let submod_oid =
        gix::hash::ObjectId::from_hex(b"1234567890abcdef1234567890abcdef12345678").unwrap();

    // Shared leaf `L` (height 0) with legacy `100664` + `treeNotSorted` order (`z` before `a`).
    let leaf_l = write_tree(&[
        (b"100664", b"z.txt", blob_small),
        (b"100644", b"a.txt", blob_empty),
        (b"120000", b"link1", sym_1),
    ]);
    // Shared subtree `S` (height 1).
    let shared_s = write_tree(&[(b"40000", b"leaf", leaf_l)]);
    // Commit 1: `S` at depth 2 (`R1 -> p1 -> S -> L`) + exact 1 MiB blob + submodule.
    let p1 = write_tree(&[(b"40000", b"s_shallow", shared_s)]);
    let r1 = write_tree(&[
        (b"100644", b"boundary.bin", blob_1mib),
        (b"40000", b"p1", p1),
        (b"160000", b"vendor", submod_oid),
    ]);

    // Commit 2: `S` at depth 5 (`R2 -> a -> b -> c -> d -> S -> L`) + large >1 MiB blob + symlink.
    let d_tree = write_tree(&[(b"40000", b"s_deep", shared_s)]);
    let c_tree = write_tree(&[(b"40000", b"d", d_tree)]);
    let b_tree = write_tree(&[(b"40000", b"c", c_tree)]);
    let a_tree = write_tree(&[(b"40000", b"b", b_tree)]);
    let r2 = write_tree(&[
        (b"40000", b"a", a_tree),
        (b"100644", b"large.bin", blob_large),
        (b"120000", b"link2", sym_2),
    ]);

    // Commit 3: `jj:trees` conflicted commit with synthetic `.jjconflict` tree.
    let conf_t1 = write_tree(&[(b"100644", b"side1.txt", blob_small)]);
    let conf_t2 = write_tree(&[(b"100644", b"side2.txt", blob_empty)]);
    let conf_t3 = write_tree(&[(b"100644", b"side3.txt", blob_1mib)]);
    let conf_synth = write_tree(&[(b"40000", b"conflict_dir", conf_t1)]);

    let write_commit = |tree: gix::hash::ObjectId,
                        parents: &[gix::hash::ObjectId],
                        extra: &[(&str, String)],
                        msg: &str| {
        let mut raw = format!("tree {tree}\n");
        for p in parents {
            raw.push_str(&format!("parent {p}\n"));
        }
        raw.push_str(
            "author Test <test@example.com> 1730000000 +0000\n\
             committer Test <test@example.com> 1730000000 +0000\n",
        );
        for (k, v) in extra {
            raw.push_str(&format!("{k} {v}\n"));
        }
        raw.push('\n');
        raw.push_str(msg);
        repo.objects
            .write_buf(gix::objs::Kind::Commit, raw.as_bytes())
            .unwrap()
    };

    let c1 = write_commit(r1, &[], &[], "c1\n");
    let c2 = write_commit(r2, &[c1], &[], "c2\n");
    let c3 = write_commit(
        conf_synth,
        &[c1, c2],
        &[("jj:trees", format!("{conf_t1} {conf_t2} {conf_t3}"))],
        "c3 merge conflict\n",
    );
    write_test_git_refs(
        &repo,
        vec![(
            "refs/heads/main".try_into().unwrap(),
            gix::refs::Target::Object(c3),
        )],
    )
    .unwrap();
}

#[tokio::test]
async fn git_importer_uses_batched_rpcs_with_strict_wave_order_and_falls_back_on_unimplemented() {
    let dir = tempfile::tempdir().unwrap();
    let repo_dir = dir.path().join("batched_src.git");
    build_mixed_batched_test_repo(&repo_dir);

    // Profile 1: Full batched support (`WriteFiles` + `WriteFileStream` + `BatchWrite`).
    let outcome =
        run_strict_order_import(repo_dir.clone(), StrictOrderServerMode::default(), true).await;
    let report = outcome.result.expect("full batched import must succeed");
    assert_eq!(report.blobs_imported, 4);
    assert_eq!(report.symlinks_imported, 2);
    assert_eq!(report.trees_imported, 13);
    assert_eq!(report.commits_imported, 3);
    assert!(outcome.published_view.lock().unwrap().is_some());
    {
        let s = outcome.stored.lock().unwrap();
        assert_eq!(s.files.len(), 4);
        assert_eq!(s.symlinks.len(), 2);
        assert_eq!(s.trees.len(), 13);
        assert_eq!(s.commits.len(), 3);
    }
    assert_eq!(outcome.counts.write_files.load(Ordering::SeqCst), 1);
    assert_eq!(outcome.counts.write_file_stream.load(Ordering::SeqCst), 1);
    assert_eq!(outcome.counts.write_file.load(Ordering::SeqCst), 0);
    assert_eq!(
        outcome.counts.batch_write_symlinks.load(Ordering::SeqCst),
        1
    );
    assert_eq!(outcome.counts.batch_write_trees.load(Ordering::SeqCst), 7);
    assert_eq!(outcome.counts.batch_write_commits.load(Ordering::SeqCst), 1);
    assert_eq!(outcome.counts.write_symlink.load(Ordering::SeqCst), 0);
    assert_eq!(outcome.counts.write_tree.load(Ordering::SeqCst), 0);
    assert_eq!(outcome.counts.write_commit.load(Ordering::SeqCst), 0);

    // Profile 2: `WriteFiles` returns UNIMPLEMENTED, `WriteFileStream` + `BatchWrite` work.
    let outcome = run_strict_order_import(
        repo_dir.clone(),
        StrictOrderServerMode {
            write_files_unimplemented: true,
            ..Default::default()
        },
        true,
    )
    .await;
    let report = outcome
        .result
        .expect("WriteFiles UNIMPLEMENTED fallback must succeed");
    assert_eq!(report.blobs_imported, 4);
    assert_eq!(outcome.stored.lock().unwrap().files.len(), 4);
    assert!(outcome.published_view.lock().unwrap().is_some());
    assert_eq!(outcome.counts.write_files.load(Ordering::SeqCst), 1);
    assert_eq!(outcome.counts.write_file_stream.load(Ordering::SeqCst), 4);
    assert_eq!(outcome.counts.write_file.load(Ordering::SeqCst), 0);
    assert_eq!(
        outcome.counts.batch_write_symlinks.load(Ordering::SeqCst),
        1
    );
    assert_eq!(outcome.counts.batch_write_trees.load(Ordering::SeqCst), 7);
    assert_eq!(outcome.counts.batch_write_commits.load(Ordering::SeqCst), 1);
    assert_eq!(outcome.counts.write_symlink.load(Ordering::SeqCst), 0);
    assert_eq!(outcome.counts.write_tree.load(Ordering::SeqCst), 0);
    assert_eq!(outcome.counts.write_commit.load(Ordering::SeqCst), 0);

    // Profile 3: `WriteFiles` and `BatchWrite` return UNIMPLEMENTED, `WriteFileStream` works.
    let outcome = run_strict_order_import(
        repo_dir.clone(),
        StrictOrderServerMode {
            write_files_unimplemented: true,
            batch_write_unimplemented: true,
            ..Default::default()
        },
        true,
    )
    .await;
    let report = outcome
        .result
        .expect("WriteFiles + BatchWrite UNIMPLEMENTED fallback must succeed");
    assert_eq!(report.trees_imported, 13);
    assert_eq!(report.commits_imported, 3);
    assert!(outcome.published_view.lock().unwrap().is_some());
    {
        let s = outcome.stored.lock().unwrap();
        assert_eq!(s.files.len(), 4);
        assert_eq!(s.symlinks.len(), 2);
        assert_eq!(s.trees.len(), 13);
        assert_eq!(s.commits.len(), 3);
    }
    // `BatchWrite` fails once on symlinks and stays disabled for trees and commits!
    assert_eq!(
        outcome.counts.batch_write_symlinks.load(Ordering::SeqCst),
        1
    );
    assert_eq!(outcome.counts.batch_write_trees.load(Ordering::SeqCst), 0);
    assert_eq!(outcome.counts.batch_write_commits.load(Ordering::SeqCst), 0);
    assert_eq!(outcome.counts.write_symlink.load(Ordering::SeqCst), 2);
    assert_eq!(outcome.counts.write_tree.load(Ordering::SeqCst), 13);
    assert_eq!(outcome.counts.write_commit.load(Ordering::SeqCst), 3);

    // Profile 4: `WriteFiles`, `WriteFileStream`, and `BatchWrite` ALL return UNIMPLEMENTED.
    let outcome = run_strict_order_import(
        repo_dir.clone(),
        StrictOrderServerMode {
            write_files_unimplemented: true,
            write_file_stream_unimplemented: true,
            batch_write_unimplemented: true,
            ..Default::default()
        },
        true,
    )
    .await;
    outcome.result.expect("full unary fallback must succeed");
    assert!(outcome.published_view.lock().unwrap().is_some());
    {
        let s = outcome.stored.lock().unwrap();
        assert_eq!(s.files.len(), 4);
        assert_eq!(s.symlinks.len(), 2);
        assert_eq!(s.trees.len(), 13);
        assert_eq!(s.commits.len(), 3);
    }
    assert_eq!(outcome.counts.write_file.load(Ordering::SeqCst), 4);
    assert_eq!(outcome.counts.write_symlink.load(Ordering::SeqCst), 2);
    assert_eq!(outcome.counts.write_tree.load(Ordering::SeqCst), 13);
    assert_eq!(outcome.counts.write_commit.load(Ordering::SeqCst), 3);

    // Profile 5: Real non-UNIMPLEMENTED errors (`RESOURCE_EXHAUSTED`) must NOT trigger fallback
    // and must NOT publish a View across blobs, symlinks, trees, and commits.
    let outcome_wf = run_strict_order_import(
        repo_dir.clone(),
        StrictOrderServerMode {
            fail_write_files_resource_exhausted: true,
            ..Default::default()
        },
        true,
    )
    .await;
    let err_wf = outcome_wf
        .result
        .expect_err("RESOURCE_EXHAUSTED from WriteFiles must fail");
    assert!(err_wf.to_string().contains("injected quota failure"));
    assert_eq!(
        outcome_wf.counts.write_file_stream.load(Ordering::SeqCst),
        0
    );
    assert_eq!(outcome_wf.counts.write_file.load(Ordering::SeqCst), 0);
    assert_eq!(
        outcome_wf.counts.batch_write_trees.load(Ordering::SeqCst),
        0
    );
    assert_eq!(outcome_wf.counts.write_tree.load(Ordering::SeqCst), 0);
    assert!(outcome_wf.published_view.lock().unwrap().is_none());

    let outcome_bw = run_strict_order_import(
        repo_dir.clone(),
        StrictOrderServerMode {
            fail_batch_write_resource_exhausted: true,
            ..Default::default()
        },
        true,
    )
    .await;
    let err_bw = outcome_bw
        .result
        .expect_err("RESOURCE_EXHAUSTED from BatchWrite must fail");
    assert!(err_bw.to_string().contains("injected batch quota failure"));
    assert_eq!(outcome_bw.counts.write_symlink.load(Ordering::SeqCst), 0);
    assert_eq!(
        outcome_bw.counts.batch_write_trees.load(Ordering::SeqCst),
        0
    );
    assert_eq!(outcome_bw.counts.write_tree.load(Ordering::SeqCst), 0);
    assert!(outcome_bw.published_view.lock().unwrap().is_none());

    let outcome_bw_trees = run_strict_order_import(
        repo_dir.clone(),
        StrictOrderServerMode {
            fail_batch_write_trees_resource_exhausted: true,
            ..Default::default()
        },
        true,
    )
    .await;
    let err_bw_trees = outcome_bw_trees
        .result
        .expect_err("RESOURCE_EXHAUSTED from tree BatchWrite must fail");
    assert!(
        err_bw_trees
            .to_string()
            .contains("injected batch quota failure")
    );
    assert_eq!(outcome_bw_trees.counts.write_tree.load(Ordering::SeqCst), 0);
    assert_eq!(
        outcome_bw_trees
            .counts
            .batch_write_commits
            .load(Ordering::SeqCst),
        0
    );
    assert!(outcome_bw_trees.published_view.lock().unwrap().is_none());

    let outcome_bw_commits = run_strict_order_import(
        repo_dir.clone(),
        StrictOrderServerMode {
            fail_batch_write_commits_resource_exhausted: true,
            ..Default::default()
        },
        true,
    )
    .await;
    let err_bw_commits = outcome_bw_commits
        .result
        .expect_err("RESOURCE_EXHAUSTED from commit BatchWrite must fail");
    assert!(
        err_bw_commits
            .to_string()
            .contains("injected batch quota failure")
    );
    assert_eq!(
        outcome_bw_commits
            .counts
            .write_commit
            .load(Ordering::SeqCst),
        0
    );
    assert!(outcome_bw_commits.published_view.lock().unwrap().is_none());

    // Profile 6: Mismatched or truncated batched responses must fail verification without
    // fallback and without publishing a View across blobs, symlinks, trees, and commits.
    let outcome_wf_bad = run_strict_order_import(
        repo_dir.clone(),
        StrictOrderServerMode {
            corrupt_write_files_response: true,
            ..Default::default()
        },
        true,
    )
    .await;
    let err_wf_bad = outcome_wf_bad
        .result
        .expect_err("mismatched WriteFiles file_ids must fail");
    assert!(err_wf_bad.to_string().contains("SHA-1 mismatch"));
    assert_eq!(
        outcome_wf_bad
            .counts
            .write_file_stream
            .load(Ordering::SeqCst),
        0
    );
    assert_eq!(outcome_wf_bad.counts.write_file.load(Ordering::SeqCst), 0);
    assert_eq!(
        outcome_wf_bad
            .counts
            .batch_write_trees
            .load(Ordering::SeqCst),
        0
    );
    assert_eq!(outcome_wf_bad.counts.write_tree.load(Ordering::SeqCst), 0);
    assert!(outcome_wf_bad.published_view.lock().unwrap().is_none());

    let outcome_bw_bad = run_strict_order_import(
        repo_dir.clone(),
        StrictOrderServerMode {
            corrupt_batch_write_symlink_response: true,
            ..Default::default()
        },
        true,
    )
    .await;
    let err_bw_bad = outcome_bw_bad
        .result
        .expect_err("truncated BatchWrite symlink_ids must fail");
    assert!(
        err_bw_bad
            .to_string()
            .contains("returned 1 symlink_ids for 2")
    );
    assert_eq!(
        outcome_bw_bad.counts.write_symlink.load(Ordering::SeqCst),
        0
    );
    assert_eq!(
        outcome_bw_bad
            .counts
            .batch_write_trees
            .load(Ordering::SeqCst),
        0
    );
    assert_eq!(outcome_bw_bad.counts.write_tree.load(Ordering::SeqCst), 0);
    assert!(outcome_bw_bad.published_view.lock().unwrap().is_none());

    let outcome_tree_bad = run_strict_order_import(
        repo_dir.clone(),
        StrictOrderServerMode {
            corrupt_batch_write_tree_response: true,
            ..Default::default()
        },
        true,
    )
    .await;
    let err_tree_bad = outcome_tree_bad
        .result
        .expect_err("mismatched BatchWrite tree_ids must fail");
    assert!(
        err_tree_bad
            .to_string()
            .contains("tree_ids[0] SHA-1 mismatch")
    );
    assert_eq!(outcome_tree_bad.counts.write_tree.load(Ordering::SeqCst), 0);
    assert_eq!(
        outcome_tree_bad
            .counts
            .batch_write_commits
            .load(Ordering::SeqCst),
        0
    );
    assert!(outcome_tree_bad.published_view.lock().unwrap().is_none());

    let outcome_commit_bad = run_strict_order_import(
        repo_dir,
        StrictOrderServerMode {
            corrupt_batch_write_commit_response: true,
            ..Default::default()
        },
        true,
    )
    .await;
    let err_commit_bad = outcome_commit_bad
        .result
        .expect_err("truncated BatchWrite commit_ids must fail");
    assert!(
        err_commit_bad
            .to_string()
            .contains("returned 2 commit_ids for 3")
    );
    assert_eq!(
        outcome_commit_bad
            .counts
            .write_commit
            .load(Ordering::SeqCst),
        0
    );
    assert!(outcome_commit_bad.published_view.lock().unwrap().is_none());
}

#[tokio::test]
async fn git_importer_batch_disabled_opt_out_skips_write_files_and_batch_write() {
    let dir = tempfile::tempdir().unwrap();
    let repo_dir = dir.path().join("batch_disabled_src.git");
    build_mixed_batched_test_repo(&repo_dir);

    // With batching disabled (`JJ_SERVER_BATCH_WRITES=0`), neither `WriteFiles` nor `BatchWrite`
    // is called even though the server supports both; blobs still prefer `WriteFileStream`.
    let outcome =
        run_strict_order_import(repo_dir.clone(), StrictOrderServerMode::default(), false).await;
    let report = outcome
        .result
        .expect("import with batching disabled must succeed");
    assert_eq!(report.blobs_imported, 4);
    assert_eq!(report.symlinks_imported, 2);
    assert_eq!(report.trees_imported, 13);
    assert_eq!(report.commits_imported, 3);
    assert!(outcome.published_view.lock().unwrap().is_some());
    {
        let s = outcome.stored.lock().unwrap();
        assert_eq!(s.files.len(), 4);
        assert_eq!(s.symlinks.len(), 2);
        assert_eq!(s.trees.len(), 13);
        assert_eq!(s.commits.len(), 3);
    }
    assert_eq!(outcome.counts.write_files.load(Ordering::SeqCst), 0);
    assert_eq!(
        outcome.counts.batch_write_symlinks.load(Ordering::SeqCst),
        0
    );
    assert_eq!(outcome.counts.batch_write_trees.load(Ordering::SeqCst), 0);
    assert_eq!(outcome.counts.batch_write_commits.load(Ordering::SeqCst), 0);
    assert_eq!(outcome.counts.write_file_stream.load(Ordering::SeqCst), 4);
    assert_eq!(outcome.counts.write_file.load(Ordering::SeqCst), 0);
    assert_eq!(outcome.counts.write_symlink.load(Ordering::SeqCst), 2);
    assert_eq!(outcome.counts.write_tree.load(Ordering::SeqCst), 13);
    assert_eq!(outcome.counts.write_commit.load(Ordering::SeqCst), 3);

    // When `WriteFileStream` is also UNIMPLEMENTED, opt-out still degrades cleanly to `WriteFile`.
    let outcome = run_strict_order_import(
        repo_dir,
        StrictOrderServerMode {
            write_file_stream_unimplemented: true,
            ..Default::default()
        },
        false,
    )
    .await;
    outcome
        .result
        .expect("batch-disabled import with unary WriteFile fallback must succeed");
    assert_eq!(outcome.stored.lock().unwrap().files.len(), 4);
    assert!(outcome.published_view.lock().unwrap().is_some());
    assert_eq!(outcome.counts.write_files.load(Ordering::SeqCst), 0);
    assert_eq!(
        outcome.counts.batch_write_symlinks.load(Ordering::SeqCst),
        0
    );
    assert_eq!(outcome.counts.batch_write_trees.load(Ordering::SeqCst), 0);
    assert_eq!(outcome.counts.batch_write_commits.load(Ordering::SeqCst), 0);
    assert_eq!(outcome.counts.write_file.load(Ordering::SeqCst), 4);
    assert_eq!(outcome.counts.write_symlink.load(Ordering::SeqCst), 2);
    assert_eq!(outcome.counts.write_tree.load(Ordering::SeqCst), 13);
    assert_eq!(outcome.counts.write_commit.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn git_importer_tree_batch_write_unimplemented_falls_back_to_write_tree() {
    // Symlink-free repo so `upload_trees_by_height` is the first caller to hit
    // `BatchWrite -> UNIMPLEMENTED` and directly exercises `upload_trees_unary_oids`.
    let dir = tempfile::tempdir().unwrap();
    let repo_dir = dir.path().join("no_symlinks.git");
    let repo = gix::init_bare(&repo_dir).unwrap();

    let raw_entry = |mode: &[u8], name: &[u8], oid: gix::hash::ObjectId| -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(mode);
        b.push(b' ');
        b.extend_from_slice(name);
        b.push(0);
        b.extend_from_slice(oid.as_bytes());
        b
    };
    let write_tree = |entries: &[(&[u8], &[u8], gix::hash::ObjectId)]| -> gix::hash::ObjectId {
        let mut body = Vec::new();
        for (m, n, oid) in entries {
            body.extend_from_slice(&raw_entry(m, n, *oid));
        }
        repo.objects
            .write_buf(gix::objs::Kind::Tree, &body)
            .unwrap()
    };

    let blob_a = repo
        .objects
        .write_buf(gix::objs::Kind::Blob, b"alpha\n")
        .unwrap();
    let blob_b = repo
        .objects
        .write_buf(gix::objs::Kind::Blob, b"beta\n")
        .unwrap();

    // Height 0: two leaf trees (one with legacy `100664` + unsorted entry order).
    let leaf_a = write_tree(&[(b"100664", b"z.txt", blob_a), (b"100644", b"a.txt", blob_b)]);
    let leaf_b = write_tree(&[(b"100644", b"b.txt", blob_b)]);
    // Height 1 and Height 2 parent trees so subsequent waves also see `batch_write_supported = false`.
    let mid = write_tree(&[(b"40000", b"la", leaf_a), (b"40000", b"lb", leaf_b)]);
    let root = write_tree(&[(b"100644", b"top.txt", blob_a), (b"40000", b"mid", mid)]);

    let write_commit =
        |tree: gix::hash::ObjectId, parent: Option<gix::hash::ObjectId>, msg: &str| {
            let mut raw = format!("tree {tree}\n");
            if let Some(p) = parent {
                raw.push_str(&format!("parent {p}\n"));
            }
            raw.push_str(
                "author Test <test@example.com> 1730000000 +0000\n\
             committer Test <test@example.com> 1730000000 +0000\n\n",
            );
            raw.push_str(msg);
            repo.objects
                .write_buf(gix::objs::Kind::Commit, raw.as_bytes())
                .unwrap()
        };
    let c1 = write_commit(leaf_a, None, "c1\n");
    let c2 = write_commit(root, Some(c1), "c2\n");
    write_test_git_refs(
        &repo,
        vec![(
            "refs/heads/main".try_into().unwrap(),
            gix::refs::Target::Object(c2),
        )],
    )
    .unwrap();
    drop(repo);

    let outcome = run_strict_order_import(
        repo_dir,
        StrictOrderServerMode {
            batch_write_unimplemented: true,
            ..Default::default()
        },
        true,
    )
    .await;
    let report = outcome
        .result
        .expect("tree BatchWrite UNIMPLEMENTED fallback must succeed");
    assert_eq!(report.blobs_imported, 2);
    assert_eq!(report.symlinks_imported, 0);
    assert_eq!(report.trees_imported, 4);
    assert_eq!(report.commits_imported, 2);
    assert!(outcome.published_view.lock().unwrap().is_some());
    {
        let s = outcome.stored.lock().unwrap();
        assert_eq!(s.files.len(), 2);
        assert!(s.symlinks.is_empty());
        assert_eq!(s.trees.len(), 4);
        assert_eq!(s.commits.len(), 2);
    }
    assert_eq!(outcome.counts.write_files.load(Ordering::SeqCst), 1);
    assert_eq!(
        outcome.counts.batch_write_symlinks.load(Ordering::SeqCst),
        0
    );
    assert_eq!(outcome.counts.batch_write_trees.load(Ordering::SeqCst), 1);
    assert_eq!(outcome.counts.batch_write_commits.load(Ordering::SeqCst), 0);
    assert_eq!(outcome.counts.write_tree.load(Ordering::SeqCst), 4);
    assert_eq!(outcome.counts.write_commit.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn git_importer_commit_batch_write_cap_and_unimplemented_fallback() {
    // Empty-tree commit chain (no blobs, no symlinks, no non-empty trees) so
    // `upload_commits_batched` is the first caller to invoke `BatchWrite`.
    let dir = tempfile::tempdir().unwrap();
    let repo_dir = dir.path().join("empty_tree_commits.git");
    let repo = gix::init_bare(&repo_dir).unwrap();
    let empty_tree = repo.objects.write_buf(gix::objs::Kind::Tree, &[]).unwrap();
    assert_eq!(empty_tree.as_bytes(), EMPTY_TREE_ID_BYTES);

    let total_commits = IMPORT_BATCH_MAX_COMMITS + 5;
    let mut prev: Option<gix::hash::ObjectId> = None;
    for i in 0..total_commits {
        let mut raw = format!("tree {empty_tree}\n");
        if let Some(p) = prev {
            raw.push_str(&format!("parent {p}\n"));
        }
        raw.push_str(&format!(
            "author Test <test@example.com> {} +0000\n\
             committer Test <test@example.com> {} +0000\n\n\
             empty commit {i}\n",
            1_730_000_000 + i as u64,
            1_730_000_000 + i as u64,
        ));
        prev = Some(
            repo.objects
                .write_buf(gix::objs::Kind::Commit, raw.as_bytes())
                .unwrap(),
        );
    }
    let tip = prev.expect("at least one commit");
    write_test_git_refs(
        &repo,
        vec![(
            "refs/heads/main".try_into().unwrap(),
            gix::refs::Target::Object(tip),
        )],
    )
    .unwrap();
    drop(repo);

    // 1. Batched path: linear commit chain splits cleanly at `IMPORT_BATCH_MAX_COMMITS` (200).
    let outcome =
        run_strict_order_import(repo_dir.clone(), StrictOrderServerMode::default(), true).await;
    let report = outcome
        .result
        .expect("batched empty-tree commit import must succeed");
    assert_eq!(report.blobs_imported, 0);
    assert_eq!(report.symlinks_imported, 0);
    assert_eq!(report.trees_imported, 0);
    assert_eq!(report.commits_imported, total_commits);
    assert!(outcome.published_view.lock().unwrap().is_some());
    assert_eq!(outcome.stored.lock().unwrap().commits.len(), total_commits);
    assert_eq!(outcome.counts.write_files.load(Ordering::SeqCst), 0);
    assert_eq!(
        outcome.counts.batch_write_symlinks.load(Ordering::SeqCst),
        0
    );
    assert_eq!(outcome.counts.batch_write_trees.load(Ordering::SeqCst), 0);
    assert_eq!(outcome.counts.batch_write_commits.load(Ordering::SeqCst), 2);
    assert_eq!(
        outcome.counts.max_commits_in_batch.load(Ordering::SeqCst),
        IMPORT_BATCH_MAX_COMMITS
    );
    assert_eq!(outcome.counts.write_commit.load(Ordering::SeqCst), 0);

    // 2. Fallback path: `upload_commits_batched` is the first caller to hit
    // `BatchWrite -> UNIMPLEMENTED`, re-reads and uploads the first batch via `write_commit_unary`,
    // and routes the remaining batch directly to `write_commit_unary` without another `BatchWrite`.
    let outcome = run_strict_order_import(
        repo_dir.clone(),
        StrictOrderServerMode {
            batch_write_unimplemented: true,
            ..Default::default()
        },
        true,
    )
    .await;
    let report = outcome
        .result
        .expect("commit BatchWrite UNIMPLEMENTED fallback must succeed");
    assert_eq!(report.commits_imported, total_commits);
    assert!(outcome.published_view.lock().unwrap().is_some());
    assert_eq!(outcome.stored.lock().unwrap().commits.len(), total_commits);
    assert_eq!(outcome.counts.write_files.load(Ordering::SeqCst), 0);
    assert_eq!(
        outcome.counts.batch_write_symlinks.load(Ordering::SeqCst),
        0
    );
    assert_eq!(outcome.counts.batch_write_trees.load(Ordering::SeqCst), 0);
    assert_eq!(outcome.counts.batch_write_commits.load(Ordering::SeqCst), 1);
    assert_eq!(
        outcome.counts.write_commit.load(Ordering::SeqCst),
        total_commits
    );

    // 3. Batch-disabled opt-out short-circuits directly to unary `WriteCommit` with zero `BatchWrite`.
    let outcome = run_strict_order_import(repo_dir, StrictOrderServerMode::default(), false).await;
    let report = outcome
        .result
        .expect("batch-disabled commit import must succeed");
    assert_eq!(report.commits_imported, total_commits);
    assert!(outcome.published_view.lock().unwrap().is_some());
    assert_eq!(outcome.stored.lock().unwrap().commits.len(), total_commits);
    assert_eq!(outcome.counts.batch_write_commits.load(Ordering::SeqCst), 0);
    assert_eq!(
        outcome.counts.write_commit.load(Ordering::SeqCst),
        total_commits
    );
}
