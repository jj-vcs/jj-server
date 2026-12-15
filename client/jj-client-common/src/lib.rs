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

//! Shared workspace metadata, `/run/jj-server/sync.sock` IPC protocol,
//! POSIX `ChangeEntry` applier, and Git SHA-1 tree hasher.

pub mod auth;
pub mod ipc;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
pub mod tree;
pub mod workspace;

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use jjserver_proto::jjserver::v1::{ChangeEntry, ChangeKind};
    use tempfile::Builder;

    use crate::test_support::isolated_temp_root;
    use crate::tree::{
        apply_changes_to_dir, hash_git_tree_from_map, hash_workspace_git_tree_sha1, LeafEntry,
        EMPTY_TREE_SHA1_HEX,
    };
    use crate::workspace::WorkspaceMeta;

    #[test]
    fn empty_and_nested_git_tree_hashes_match_git_spec() {
        let empty = BTreeMap::new();
        assert_eq!(hash_git_tree_from_map(&empty), EMPTY_TREE_SHA1_HEX);

        let dir = Builder::new()
            .prefix("common-tree-")
            .tempdir_in(isolated_temp_root())
            .unwrap();
        let changes = vec![
            ChangeEntry {
                path: "foo-bar".into(),
                kind: ChangeKind::File as i32,
                content: b"dash\n".to_vec(),
                symlink_target: String::new(),
                executable: false,
                seq: 1,
            },
            ChangeEntry {
                path: "foo/run.sh".into(),
                kind: ChangeKind::Executable as i32,
                content: b"#!/bin/sh\necho hi\n".to_vec(),
                symlink_target: String::new(),
                executable: true,
                seq: 2,
            },
            ChangeEntry {
                path: "foo.txt".into(),
                kind: ChangeKind::Symlink as i32,
                content: Vec::new(),
                symlink_target: "foo-bar".into(),
                executable: false,
                seq: 3,
            },
        ];
        apply_changes_to_dir(dir.path(), &changes).unwrap();
        let disk_hash = hash_workspace_git_tree_sha1(dir.path(), false).unwrap();

        let mut expected = BTreeMap::new();
        expected.insert(
            "foo-bar".into(),
            LeafEntry::File {
                content: b"dash\n".to_vec(),
                executable: false,
            },
        );
        expected.insert(
            "foo/run.sh".into(),
            LeafEntry::File {
                content: b"#!/bin/sh\necho hi\n".to_vec(),
                executable: true,
            },
        );
        expected.insert(
            "foo.txt".into(),
            LeafEntry::Symlink {
                target: "foo-bar".into(),
            },
        );
        assert_eq!(disk_hash, hash_git_tree_from_map(&expected));
    }

    #[test]
    fn workspace_meta_save_and_discover_from_subdir() {
        let dir = Builder::new()
            .prefix("common-ws-")
            .tempdir_in(isolated_temp_root())
            .unwrap();
        let meta = WorkspaceMeta {
            server_url: "http://127.0.0.1:50051".into(),
            project_id: "demo-workload".into(),
            repo_id: "demo-workload-a1".into(),
            workspace_id: "demo-workload-a1/default".into(),
            workspace_dir: dir.path().to_string_lossy().into_owned(),
            sync_sock: "/tmp/test-sync.sock".into(),
            mount_control_socket: None,
            wc_commit_id: "a".repeat(40),
            wc_change_id: "k".repeat(32),
            operation_id: "b".repeat(32),
            tree_id: EMPTY_TREE_SHA1_HEX.into(),
        };
        meta.save(dir.path()).unwrap();

        let nested = dir.path().join("shop/currency");
        std::fs::create_dir_all(&nested).unwrap();
        let (root, loaded) = WorkspaceMeta::discover(&nested).unwrap();
        assert_eq!(root, dir.path());
        assert_eq!(loaded.workspace_id, "demo-workload-a1/default");
    }
}
