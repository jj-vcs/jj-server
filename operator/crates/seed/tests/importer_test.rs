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

use std::io::Cursor;
use std::sync::{Arc, Mutex};

use flate2::write::GzEncoder;
use flate2::Compression;
use jj_server_operator_seed::{
    delete_repositories, extract_tar_gz, import_archive_from_reader, normalize_tar_path,
    parse_expected_seq_message, AdminRpc, ImportOptions, WorkspacesRpc,
};
use jjserver_proto::jjserver::v1::{
    action, ChangeEntry, ChangeKind, CloseWorkspaceRequest, CloseWorkspaceResponse,
    DeleteRepositoryRequest, DeleteRepositoryResponse, OpenWorkspaceRequest, OpenWorkspaceResponse,
    QueryRequest, QueryResponse, RunActionsRequest, RunActionsResponse, WriteChangesRequest,
    WriteChangesResponse,
};
use tar::{Builder, EntryType, Header};
use tonic::Status;

struct TarItem<'a> {
    name: &'a str,
    entry_type: EntryType,
    mode: u32,
    body: &'a [u8],
    link_target: &'a str,
}

fn build_test_tar_gz(items: &[TarItem<'_>]) -> Vec<u8> {
    let mut gz = GzEncoder::new(Vec::new(), Compression::default());
    {
        let mut tw = Builder::new(&mut gz);
        for item in items {
            let mut hdr = Header::new_gnu();
            hdr.set_entry_type(item.entry_type);
            hdr.set_mode(item.mode);
            if item.entry_type == EntryType::Directory || item.entry_type == EntryType::Symlink {
                hdr.set_size(0);
            } else {
                hdr.set_size(item.body.len() as u64);
            }
            if item.entry_type == EntryType::Symlink {
                tw.append_link(&mut hdr, item.name, item.link_target)
                    .expect("append symlink");
            } else if item.entry_type == EntryType::Directory {
                tw.append_data(&mut hdr, item.name, &[][..])
                    .expect("append dir");
            } else {
                tw.append_data(&mut hdr, item.name, item.body)
                    .expect("append file");
            }
        }
        tw.finish().expect("finish tar");
    }
    gz.finish().expect("finish gzip")
}

fn build_raw_path_tar_gz(raw_path: &str, body: &[u8]) -> Vec<u8> {
    let mut gz = GzEncoder::new(Vec::new(), Compression::default());
    {
        let mut hdr = Header::new_gnu();
        hdr.set_entry_type(EntryType::Regular);
        hdr.set_mode(0o644);
        hdr.set_size(body.len() as u64);
        let raw_bytes = raw_path.as_bytes();
        hdr.as_mut_bytes()[..raw_bytes.len()].copy_from_slice(raw_bytes);
        hdr.set_cksum();

        let mut tw = Builder::new(&mut gz);
        tw.append(&hdr, body).expect("append raw header");
        tw.finish().expect("finish tar");
    }
    gz.finish().expect("finish gzip")
}

#[test]
fn extract_tar_gz_validation_and_normalization() {
    let archive = build_test_tar_gz(&[
        TarItem {
            name: ".",
            entry_type: EntryType::Directory,
            mode: 0o755,
            body: b"",
            link_target: "",
        },
        TarItem {
            name: "./.jj/repo/state",
            entry_type: EntryType::Regular,
            mode: 0o644,
            body: b"ignored",
            link_target: "",
        },
        TarItem {
            name: "./.git/HEAD",
            entry_type: EntryType::Regular,
            mode: 0o644,
            body: b"ignored",
            link_target: "",
        },
        TarItem {
            name: "./MODULE.bazel",
            entry_type: EntryType::Regular,
            mode: 0o644,
            body: b"module(name = \"shop\")\n",
            link_target: "",
        },
        TarItem {
            name: "./scripts/run.sh",
            entry_type: EntryType::Regular,
            mode: 0o755,
            body: b"#!/bin/sh\necho ok\n",
            link_target: "",
        },
        TarItem {
            name: "./latest_run",
            entry_type: EntryType::Symlink,
            mode: 0o777,
            body: b"",
            link_target: "scripts/run.sh",
        },
    ]);

    let entries = extract_tar_gz(Cursor::new(archive)).expect("extract_tar_gz");
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0].path, "MODULE.bazel");
    assert_eq!(entries[0].kind, ChangeKind::File as i32);
    assert!(!entries[0].executable);

    assert_eq!(entries[1].path, "latest_run");
    assert_eq!(entries[1].kind, ChangeKind::Symlink as i32);
    assert_eq!(entries[1].symlink_target, "scripts/run.sh");

    assert_eq!(entries[2].path, "scripts/run.sh");
    assert_eq!(entries[2].kind, ChangeKind::Executable as i32);
    assert!(entries[2].executable);

    let traversal = build_raw_path_tar_gz("../escape.txt", b"nope");
    let err = extract_tar_gz(Cursor::new(traversal)).unwrap_err();
    assert!(
        err.to_string().contains("escapes workspace root"),
        "unexpected traversal error: {err}"
    );

    let abs = build_raw_path_tar_gz("/etc/passwd", b"nope");
    let err = extract_tar_gz(Cursor::new(abs)).unwrap_err();
    assert!(
        err.to_string().contains("absolute path"),
        "unexpected absolute path error: {err}"
    );

    assert_eq!(
        normalize_tar_path("./a/b/../c.txt").unwrap().as_deref(),
        Some("a/c.txt")
    );
    assert_eq!(normalize_tar_path(".jj/op_heads").unwrap(), None);
    assert_eq!(normalize_tar_path(".git/config").unwrap(), None);
}

#[test]
fn parse_expected_seq_variants() {
    assert_eq!(
        parse_expected_seq_message("first_seq mismatch: expected 42, got 1"),
        Some(42)
    );
    assert_eq!(parse_expected_seq_message("seq mismatch want 9"), Some(9));
    assert_eq!(parse_expected_seq_message("expected 0"), None);
    assert_eq!(parse_expected_seq_message("unrelated error"), None);
}

#[derive(Default)]
struct MockWsState {
    applied_seq: i64,
    batches: Vec<(i64, Vec<ChangeEntry>)>,
    reset_to_root: bool,
    committed: bool,
    bookmark_set: Option<String>,
    closed: bool,
    return_empty_created_commit: bool,
}

struct MockWorkspacesClient {
    state: Arc<Mutex<MockWsState>>,
}

#[async_trait::async_trait]
impl WorkspacesRpc for MockWorkspacesClient {
    async fn open_workspace(
        &mut self,
        req: OpenWorkspaceRequest,
    ) -> Result<OpenWorkspaceResponse, Status> {
        Ok(OpenWorkspaceResponse {
            workspace_id: format!("{}/{}", req.repo_id, req.name),
            wc_commit_id: "0".repeat(40),
            wc_change_id: "a".repeat(32),
            operation_id: "1".repeat(32),
            tree_id: "4b825dc642cb6eb9a060e54bf8d69288fbee4904".to_string(),
        })
    }

    async fn write_changes(
        &mut self,
        req: WriteChangesRequest,
    ) -> Result<WriteChangesResponse, Status> {
        let mut st = self.state.lock().unwrap();
        let expected = st.applied_seq + 1;
        if req.first_seq != expected {
            return Err(Status::failed_precondition(format!(
                "first_seq mismatch: expected {expected}, got {}",
                req.first_seq
            )));
        }
        if !req.changes.is_empty() {
            let last_seq = req.changes.last().unwrap().seq;
            st.batches.push((req.first_seq, req.changes));
            st.applied_seq = last_seq;
        }
        Ok(WriteChangesResponse {
            applied_seq: st.applied_seq,
            pending_bytes: 0,
        })
    }

    async fn run_actions(&mut self, req: RunActionsRequest) -> Result<RunActionsResponse, Status> {
        let mut st = self.state.lock().unwrap();
        for act in &req.actions {
            match &act.action {
                Some(action::Action::New(n)) => {
                    if n.parent_revisions == vec!["root()"] {
                        st.reset_to_root = true;
                    }
                }
                Some(action::Action::Commit(_)) => {
                    st.committed = true;
                }
                Some(action::Action::BookmarkSet(b)) => {
                    st.bookmark_set = Some(b.name.clone());
                }
                _ => {}
            }
        }
        let created_commit_id = if st.committed && !st.return_empty_created_commit {
            "0123456789abcdef0123456789abcdef01234567".to_string()
        } else {
            String::new()
        };
        Ok(RunActionsResponse {
            wc_commit_id: "f".repeat(40),
            wc_change_id: "e".repeat(32),
            operation_id: "op-1234".to_string(),
            created_commit_id,
            ..Default::default()
        })
    }

    async fn query(&mut self, req: QueryRequest) -> Result<QueryResponse, Status> {
        assert_eq!(req.command, "resolve");
        Ok(QueryResponse {
            resolved_commit_ids: vec!["fedcba9876543210fedcba9876543210fedcba98".to_string()],
            ..Default::default()
        })
    }

    async fn close_workspace(
        &mut self,
        _req: CloseWorkspaceRequest,
    ) -> Result<CloseWorkspaceResponse, Status> {
        self.state.lock().unwrap().closed = true;
        Ok(CloseWorkspaceResponse { closed: true })
    }
}

#[tokio::test]
async fn import_archive_handles_reopened_seq_probe_batching_and_query_fallback() {
    let archive = build_test_tar_gz(&[
        TarItem {
            name: "./MODULE.bazel",
            entry_type: EntryType::Regular,
            mode: 0o644,
            body: b"module(name = \"demo\")\n",
            link_target: "",
        },
        TarItem {
            name: "./bin/check.sh",
            entry_type: EntryType::Regular,
            mode: 0o755,
            body: b"#!/bin/sh\nexit 0\n",
            link_target: "",
        },
        TarItem {
            name: "./bin/current",
            entry_type: EntryType::Symlink,
            mode: 0o777,
            body: b"",
            link_target: "check.sh",
        },
        TarItem {
            name: "./README.md",
            entry_type: EntryType::Regular,
            mode: 0o644,
            body: b"# demo workload readme\n",
            link_target: "",
        },
    ]);

    // Simulate reopened workspace at applied_seq = 10 with small max_batch_bytes = 32.
    let state = Arc::new(Mutex::new(MockWsState {
        applied_seq: 10,
        return_empty_created_commit: true,
        ..Default::default()
    }));
    let mut client = MockWorkspacesClient {
        state: Arc::clone(&state),
    };

    let res = import_archive_from_reader(
        &mut client,
        &ImportOptions {
            project_id: "demo-workload".to_string(),
            repo_id: "demo-workload-integration".to_string(),
            workspace_name: "main".to_string(),
            bookmark_name: "main".to_string(),
            commit_message: String::new(),
            archive_path: String::new(),
            max_batch_bytes: 32,
            close_workspace: true,
        },
        Cursor::new(archive),
    )
    .await
    .expect("import_archive_from_reader");

    assert_eq!(res.project_id, "demo-workload");
    assert_eq!(res.integration_repo_id, "demo-workload-integration");
    assert_eq!(res.workspace_id, "demo-workload-integration/main");
    assert_eq!(
        res.base_commit_id,
        "fedcba9876543210fedcba9876543210fedcba98"
    );
    assert_eq!(res.file_count, 4);

    let st = state.lock().unwrap();
    assert!(st.reset_to_root);
    assert!(st.committed);
    assert_eq!(st.bookmark_set.as_deref(), Some("main"));
    assert!(st.closed);
    assert!(
        st.batches.len() >= 2,
        "expected multiple WriteChanges batches"
    );
    assert_eq!(st.batches[0].0, 11);
    assert_eq!(st.applied_seq, 14);
}

struct MockAdminClient {
    deleted: Vec<(String, String)>,
}

#[async_trait::async_trait]
impl AdminRpc for MockAdminClient {
    async fn delete_repository(
        &mut self,
        req: DeleteRepositoryRequest,
    ) -> Result<DeleteRepositoryResponse, Status> {
        self.deleted.push((req.project_id, req.repo_id));
        Ok(DeleteRepositoryResponse { deleted: true })
    }
}

#[tokio::test]
async fn delete_repositories_protects_integration_repo() {
    let mut admin = MockAdminClient {
        deleted: Vec::new(),
    };
    let count = delete_repositories(
        &mut admin,
        "demo-workload",
        "demo-workload-integration",
        &[
            "demo-workload-integration".to_string(),
            "demo-workload-t01".to_string(),
            " ".to_string(),
            "demo-workload-t02".to_string(),
        ],
    )
    .await
    .expect("delete_repositories");

    assert_eq!(count, 2);
    assert_eq!(
        admin.deleted,
        vec![
            ("demo-workload".to_string(), "demo-workload-t01".to_string()),
            ("demo-workload".to_string(), "demo-workload-t02".to_string()),
        ]
    );
}
