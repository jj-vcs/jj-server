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

//! Generated Protocol Buffer and tonic gRPC bindings for jj-server.

#[allow(clippy::result_large_err)]
pub mod commit_store {
    pub mod backend {
        tonic::include_proto!("commit_store.backend");
    }

    pub mod op_store {
        tonic::include_proto!("commit_store.op_store");
    }
}

#[allow(clippy::result_large_err, clippy::doc_lazy_continuation)]
pub mod jjserver {
    pub mod v1 {
        tonic::include_proto!("jjserver.v1");
    }

    pub mod build {
        pub mod v1 {
            tonic::include_proto!("jjserver.build.v1");
        }
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use crate::commit_store::{
        backend::{backend_service_server::BackendServiceServer, Commit, WriteFileRequest},
        op_store::{op_store_service_server::OpStoreServiceServer, Operation, View},
    };
    use crate::jjserver::build::v1::{
        builds_server::BuildsServer, BuildRequest, BuildStats, TargetResult, TargetStatus,
        TestRequest, WarmRequest,
    };
    use crate::jjserver::v1::{
        action, admin_server::AdminServer, batch_write_file_item, batch_write_item,
        batch_write_result, provenance_server::ProvenanceServer, resolve_commit_prefix_response,
        resolve_operation_prefix_response, store_ext_server::StoreExtServer,
        workspaces_server::WorkspacesServer, AbandonAction, AbortChunkedFileWriteRequest, Action,
        AssociationType, BatchUpdateOpHeadsItem, BatchWriteCommitItem, BatchWriteFileItem,
        BatchWriteItem, BatchWriteRequest, BatchWriteResponse, BatchWriteResult,
        BatchWriteTreeItem, BookmarkSetAction, ChangeEntry, ChangeKind, CheckoutRequest,
        CloseWorkspaceRequest, CommitAction, ContextType, DescribeAction, EditAction,
        EnsureRepositoryRequest, EntityAssociation, EntityContext, EntityKind,
        FinalizeChunkedFileWriteRequest, InitiateChunkedFileWriteRequest, MergeAction, NewAction,
        ObjectFormat, OpenWorkspaceRequest, QueryRequest, ReadBlobRequest, ReadBlobResponse,
        ReadTreeRequest, ReadTreeResponse, RebaseAction, ReconcileOpHeadsRequest,
        ReconcileOpHeadsResponse, RecordEntityContextRequest, RegisterProjectRequest,
        ResolveCommitPrefixRequest, ResolveCommitPrefixResponse, ResolveOperationPrefixRequest,
        ResolveOperationPrefixResponse, RestoreAction, RunActionsRequest, SquashAction, TreeEntry,
        TreeEntryKind, WriteChangesRequest, WriteFileChunkRequest,
    };

    #[test]
    fn commit_store_roundtrip() {
        let commit = Commit {
            commit_id: vec![0xaa; 20],
            change_id: vec![0xbb; 16],
            parent_commit_ids: vec![vec![0x00; 20]],
            root_tree_id: vec![vec![0x4b; 20]],
            description: "initial seed".to_string(),
            ..Default::default()
        };
        let encoded = commit.encode_to_vec();
        let decoded = Commit::decode(encoded.as_slice()).expect("decode Commit");
        assert_eq!(decoded.commit_id, vec![0xaa; 20]);
        assert_eq!(decoded.description, "initial seed");

        let wf = WriteFileRequest {
            repo_id: "demo-repo".to_string(),
            content: b"hello world\n".to_vec(),
        };
        let wf_decoded =
            WriteFileRequest::decode(wf.encode_to_vec().as_slice()).expect("decode WriteFile");
        assert_eq!(wf_decoded.content, b"hello world\n");

        let view = View {
            head_ids: vec![vec![0x11; 20]],
            ..Default::default()
        };
        let view_decoded = View::decode(view.encode_to_vec().as_slice()).expect("decode View");
        assert_eq!(view_decoded.head_ids.len(), 1);

        let op = Operation {
            view_id: vec![0x22; 16],
            commit_predecessors_set: true,
            ..Default::default()
        };
        let op_decoded =
            Operation::decode(op.encode_to_vec().as_slice()).expect("decode Operation");
        assert!(op_decoded.commit_predecessors_set);
    }

    #[test]
    fn workspaces_all_ten_actions_roundtrip() {
        let req = RunActionsRequest {
            workspace_id: "demo-workload-actor-1/default".to_string(),
            min_seq: 42,
            actions: vec![
                Action {
                    action: Some(action::Action::New(NewAction {
                        parent_revisions: vec!["main".into()],
                        message: "start work".into(),
                        no_edit: false,
                    })),
                },
                Action {
                    action: Some(action::Action::Commit(CommitAction {
                        message: "t01: Add currency".into(),
                        paths: vec!["shop/currency/currency.py".into()],
                    })),
                },
                Action {
                    action: Some(action::Action::Describe(DescribeAction {
                        revision: "@".into(),
                        message: "wip".into(),
                    })),
                },
                Action {
                    action: Some(action::Action::Edit(EditAction {
                        revision: "@-".into(),
                    })),
                },
                Action {
                    action: Some(action::Action::Rebase(RebaseAction {
                        sources: vec!["@".into()],
                        revisions: vec![],
                        destinations: vec!["main".into()],
                        insert_after: vec![],
                        insert_before: vec![],
                        skip_emptied: true,
                    })),
                },
                Action {
                    action: Some(action::Action::Squash(SquashAction {
                        sources: vec!["@".into()],
                        destination: "@-".into(),
                        message: "squashed".into(),
                        keep_emptied: false,
                        paths: vec![],
                    })),
                },
                Action {
                    action: Some(action::Action::Abandon(AbandonAction {
                        revisions: vec!["deadbeef".into()],
                    })),
                },
                Action {
                    action: Some(action::Action::Restore(RestoreAction {
                        from_revision: "@-".into(),
                        into_revision: "@".into(),
                        paths: vec!["README.md".into()],
                    })),
                },
                Action {
                    action: Some(action::Action::BookmarkSet(BookmarkSetAction {
                        name: "main".into(),
                        revision: "@-".into(),
                        allow_backwards: false,
                    })),
                },
                Action {
                    action: Some(action::Action::Merge(MergeAction {
                        parent_revisions: vec!["c1".into(), "c2".into()],
                        message: "Merge 2 agent heads".into(),
                        bookmark_name: "main".into(),
                    })),
                },
            ],
        };

        let bytes = req.encode_to_vec();
        let decoded =
            RunActionsRequest::decode(bytes.as_slice()).expect("decode RunActionsRequest");
        assert_eq!(decoded.workspace_id, "demo-workload-actor-1/default");
        assert_eq!(decoded.min_seq, 42);
        assert_eq!(decoded.actions.len(), 10);

        let wc = WriteChangesRequest {
            workspace_id: decoded.workspace_id.clone(),
            first_seq: 1,
            changes: vec![ChangeEntry {
                path: "shop/currency/currency.py".into(),
                kind: ChangeKind::File as i32,
                content: b"def format_price(c, code): ...\n".to_vec(),
                symlink_target: String::new(),
                executable: false,
                seq: 1,
            }],
        };
        let wc_dec = WriteChangesRequest::decode(wc.encode_to_vec().as_slice()).unwrap();
        assert_eq!(wc_dec.changes[0].kind(), ChangeKind::File);

        let _ = OpenWorkspaceRequest {
            project_id: "demo-workload".into(),
            repo_id: "demo-workload-a1".into(),
            name: "default".into(),
            base_commit_id: "0".repeat(40),
        };
        let _ = QueryRequest {
            workspace_id: "w".into(),
            min_seq: 1,
            command: "status".into(),
            args: vec![],
            max_bytes: 65536,
        };
        let _ = CheckoutRequest {
            project_id: "demo-workload".into(),
            repo_id: "r".into(),
            from_tree_id: String::new(),
            to_commit_id: "a".repeat(40),
        };
        let _ = CloseWorkspaceRequest {
            workspace_id: "w".into(),
        };
        let rt_req = ReadTreeRequest {
            project_id: "demo-workload".into(),
            tree_id: "4b825dc642cb6eb9a060e54bf8d69288fbee4904".into(),
        };
        let rt_req_dec = ReadTreeRequest::decode(rt_req.encode_to_vec().as_slice()).unwrap();
        assert_eq!(rt_req_dec.project_id, "demo-workload");
        let rt_resp = ReadTreeResponse {
            tree_id: rt_req.tree_id.clone(),
            entries: vec![TreeEntry {
                name: "run.sh".into(),
                kind: TreeEntryKind::Executable as i32,
                object_id: "3b18e512dba79e4c8300dd08aeb37f8e728b8dad".into(),
                size_bytes: 12,
                executable: true,
                symlink_target: String::new(),
            }],
        };
        let rt_resp_dec = ReadTreeResponse::decode(rt_resp.encode_to_vec().as_slice()).unwrap();
        assert_eq!(rt_resp_dec.entries[0].kind(), TreeEntryKind::Executable);
        assert_eq!(rt_resp_dec.entries[0].size_bytes, 12);

        let rb_req = ReadBlobRequest {
            project_id: "demo-workload".into(),
            object_id: "3b18e512dba79e4c8300dd08aeb37f8e728b8dad".into(),
            offset: 6,
            length: 6,
        };
        let rb_req_dec = ReadBlobRequest::decode(rb_req.encode_to_vec().as_slice()).unwrap();
        assert_eq!(rb_req_dec.offset, 6);
        let rb_resp = ReadBlobResponse {
            chunk: b"world\n".to_vec(),
            total_size: 12,
            eof: true,
        };
        let rb_resp_dec = ReadBlobResponse::decode(rb_resp.encode_to_vec().as_slice()).unwrap();
        assert_eq!(rb_resp_dec.chunk, b"world\n");
        assert!(rb_resp_dec.eof);
    }

    #[test]
    fn admin_provenance_and_builds_roundtrip() {
        let reg = RegisterProjectRequest {
            project_id: "demo-workload".into(),
            object_format: ObjectFormat::Sha1 as i32,
        };
        let reg_dec = RegisterProjectRequest::decode(reg.encode_to_vec().as_slice()).unwrap();
        assert_eq!(reg_dec.object_format(), ObjectFormat::Sha1);

        let ctx_req = RecordEntityContextRequest {
            context: Some(EntityContext {
                entity_uri: "projects/demo-workload/commits/abc123".into(),
                context_id: "ctx-1".into(),
                context_type: ContextType::VerifyTestResult as i32,
                json: r#"{"passed":true}"#.into(),
                payload: vec![],
                payload_key: String::new(),
                fingerprint: "sha256:1234".into(),
                project_id: "demo-workload".into(),
                repo_id: "demo-workload-t01".into(),
                actor_sub: "actor/jj-server-agents/t01".into(),
                actor_uid: "uid-01".into(),
                created_at_unix_ms: 1700000000000,
            }),
            entity_kind: EntityKind::Commit as i32,
            retention_days: 60,
        };
        let ctx_dec =
            RecordEntityContextRequest::decode(ctx_req.encode_to_vec().as_slice()).unwrap();
        assert_eq!(
            ctx_dec.context.unwrap().context_type(),
            ContextType::VerifyTestResult
        );

        let assoc = EntityAssociation {
            source_uri: "projects/demo-workload/commits/abc123".into(),
            target_uri: "tasks/t01".into(),
            association_type: AssociationType::AuthoredBy as i32,
            created_at_unix_ms: 1700000000000,
        };
        let assoc_dec = EntityAssociation::decode(assoc.encode_to_vec().as_slice()).unwrap();
        assert_eq!(assoc_dec.association_type(), AssociationType::AuthoredBy);

        let warm = WarmRequest {
            project_id: "demo-workload".into(),
            base_commit_id: "a".repeat(40),
            targets: vec!["//...".into()],
        };
        let warm_dec = WarmRequest::decode(warm.encode_to_vec().as_slice()).unwrap();
        assert_eq!(warm_dec.targets, vec!["//..."]);

        let tr = TargetResult {
            target: "//shop/currency:currency_test".into(),
            status: TargetStatus::Passed as i32,
            passed: true,
            duration_ms: 350,
            log_excerpt: String::new(),
        };
        assert_eq!(tr.status(), TargetStatus::Passed);
        let _ = TestRequest::default();
        let _ = BuildRequest::default();
        let stats = BuildStats {
            total_actions: 10,
            remote_cache_hits: 8,
            remote_executions: 2,
            local_executions: 0,
            server_pid: 4242,
            packages_loaded: 3,
        };
        let stats_dec = BuildStats::decode(stats.encode_to_vec().as_slice()).unwrap();
        assert_eq!(stats_dec.server_pid, 4242);
        assert_eq!(stats_dec.packages_loaded, 3);
    }

    #[test]
    fn tonic_service_names_match_contracts() {
        use tonic::server::NamedService;
        assert_eq!(
            <BackendServiceServer<()> as NamedService>::NAME,
            "commit_store.backend.BackendService"
        );
        assert_eq!(
            <OpStoreServiceServer<()> as NamedService>::NAME,
            "commit_store.op_store.OpStoreService"
        );
        assert_eq!(
            <WorkspacesServer<()> as NamedService>::NAME,
            "jjserver.v1.Workspaces"
        );
        assert_eq!(
            <StoreExtServer<()> as NamedService>::NAME,
            "jjserver.v1.StoreExt"
        );
        assert_eq!(<AdminServer<()> as NamedService>::NAME, "jjserver.v1.Admin");
        assert_eq!(
            <ProvenanceServer<()> as NamedService>::NAME,
            "jjserver.v1.Provenance"
        );
        assert_eq!(
            <BuildsServer<()> as NamedService>::NAME,
            "jjserver.build.v1.Builds"
        );
    }

    #[test]
    fn store_ext_roundtrip() {
        let ensure = EnsureRepositoryRequest {
            project_id: "demo-workload".into(),
            repo_id: "demo-workload-a1".into(),
        };
        let ensure_dec =
            EnsureRepositoryRequest::decode(ensure.encode_to_vec().as_slice()).unwrap();
        assert_eq!(ensure_dec.repo_id, "demo-workload-a1");

        let rec_req = ReconcileOpHeadsRequest {
            project_id: "demo-workload".into(),
            repo_id: "demo-workload-a1".into(),
        };
        let rec_dec = ReconcileOpHeadsRequest::decode(rec_req.encode_to_vec().as_slice()).unwrap();
        assert_eq!(rec_dec.project_id, "demo-workload");

        let rec_resp = ReconcileOpHeadsResponse {
            op_head_id: vec![0x33; 16],
            reconciled: true,
            merged_head_count: 4,
        };
        let rec_resp_dec =
            ReconcileOpHeadsResponse::decode(rec_resp.encode_to_vec().as_slice()).unwrap();
        assert_eq!(rec_resp_dec.merged_head_count, 4);
        assert!(rec_resp_dec.reconciled);

        let batch = BatchWriteRequest {
            project_id: "demo-workload".into(),
            repo_id: "demo-workload-a1".into(),
            items: vec![
                BatchWriteItem {
                    item: Some(batch_write_item::Item::File(BatchWriteFileItem {
                        content: Some(batch_write_file_item::Content::RawContent(b"blob".to_vec())),
                        expected_id: Some(vec![0xaa; 20]),
                    })),
                },
                BatchWriteItem {
                    item: Some(batch_write_item::Item::Tree(BatchWriteTreeItem {
                        entries: vec![],
                        expected_id: Some(vec![0x4b; 20]),
                        raw_git_tree: Some(b"100644 README\0\x11\x11\x11\x11\x11\x11\x11\x11\x11\x11\x11\x11\x11\x11\x11\x11\x11\x11\x11\x11".to_vec()),
                    })),
                },
                BatchWriteItem {
                    item: Some(batch_write_item::Item::Commit(BatchWriteCommitItem {
                        commit: None,
                        expected_id: Some(vec![0x5c; 20]),
                        raw_git_commit: Some(b"tree 4b825dc642cb6eb9a060e54bf8d69288fbee4904\nauthor A <a@b> 0 +0000\ncommitter A <a@b> 0 +0000\n\nhi\n".to_vec()),
                    })),
                },
                BatchWriteItem {
                    item: Some(batch_write_item::Item::OpHeads(BatchUpdateOpHeadsItem {
                        old_op_head_ids: vec![vec![0x01; 16]],
                        new_op_head_id: vec![0x02; 16],
                    })),
                },
            ],
        };
        let batch_dec = BatchWriteRequest::decode(batch.encode_to_vec().as_slice()).unwrap();
        assert_eq!(batch_dec.items.len(), 4);
        match &batch_dec.items[1].item {
            Some(batch_write_item::Item::Tree(t)) => {
                assert!(t
                    .raw_git_tree
                    .as_deref()
                    .is_some_and(|b| b.starts_with(b"100644 README\0")));
            }
            other => panic!("expected Tree item, got {other:?}"),
        }
        match &batch_dec.items[2].item {
            Some(batch_write_item::Item::Commit(c)) => {
                assert!(c.commit.is_none());
                assert!(c
                    .raw_git_commit
                    .as_deref()
                    .is_some_and(|b| b.starts_with(b"tree ")));
            }
            other => panic!("expected Commit item, got {other:?}"),
        }

        let batch_resp = BatchWriteResponse {
            results: vec![BatchWriteResult {
                result: Some(batch_write_result::Result::FileId(vec![0xaa; 20])),
            }],
        };
        assert_eq!(
            BatchWriteResponse::decode(batch_resp.encode_to_vec().as_slice())
                .unwrap()
                .results
                .len(),
            1
        );

        let cp = ResolveCommitPrefixResponse {
            resolution: Some(resolve_commit_prefix_response::Resolution::CommitId(
                vec![0x11; 20],
            )),
        };
        assert!(
            ResolveCommitPrefixResponse::decode(cp.encode_to_vec().as_slice())
                .unwrap()
                .resolution
                .is_some()
        );
        let _ = ResolveCommitPrefixRequest::default();

        let op_p = ResolveOperationPrefixResponse {
            resolution: Some(resolve_operation_prefix_response::Resolution::Missing(true)),
        };
        assert!(
            ResolveOperationPrefixResponse::decode(op_p.encode_to_vec().as_slice())
                .unwrap()
                .resolution
                .is_some()
        );
        let _ = ResolveOperationPrefixRequest::default();

        let _ = InitiateChunkedFileWriteRequest::default();
        let _ = WriteFileChunkRequest::default();
        let _ = FinalizeChunkedFileWriteRequest::default();
        let _ = AbortChunkedFileWriteRequest::default();
    }
}
