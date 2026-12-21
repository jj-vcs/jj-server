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

//! Reads through jj-server-daemon recover directly when the daemon dies or stops mid-process.
//! The routing settings are process environment, so each case runs in a child process of this
//! test binary that gets them through `Command::env`.

#![cfg(unix)]

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use futures::StreamExt as _;
use jj_lib::backend::{
    Backend as _, ChangeId, Commit, CommitId, CopyId, FileId, MillisSinceEpoch, Signature,
    SymlinkId, Timestamp, Tree, TreeId, TreeValue,
};
use jj_lib::merge::Merge;
use jj_lib::repo_path::{RepoPath, RepoPathComponentBuf};
use jj_server_lib::backend::JjServerBackend;
use jj_server_lib::op_heads_store::JjServerOpHeadsStore;
use jj_server_lib::util::JjServerConfig;

fn daemon_pid(state_dir: &Path) -> String {
    let raw = fs::read_to_string(state_dir.join("daemon.json")).expect("daemon should be running");
    let info: serde_json::Value = serde_json::from_str(&raw).unwrap();
    info["pid"].as_u64().unwrap().to_string()
}

fn signal(sig: &str, pid: &str) {
    let _ = std::process::Command::new("kill").args([sig, pid]).status();
}

struct KillOnDrop(Vec<String>);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        for pid in &self.0 {
            signal("-CONT", pid);
            signal("-KILL", pid);
        }
    }
}

/// Selects the case [`read_retry_case`] runs; unset in a normal test run.
const CASE_ENV: &str = "JJ_SERVER_TEST_READ_RETRY_CASE";

#[test]
fn test_reads_retry_directly_when_daemon_dies_or_stops() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cases = [
        "killed",
        "killed_reconcile",
        "stopped",
        "stopped_reconcile",
        "relayed",
        "commit",
        "tree",
        "symlink",
        "file",
        "file_killed_mid_read",
        "file_stopped_mid_read",
        "slice_mid_read",
        "list_commits",
    ];
    for case in cases {
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["read_retry_case", "--exact", "--ignored", "--nocapture"])
            .env(CASE_ENV, case)
            .env("JJ_SERVER_USE_DAEMON", "1")
            .env("JJ_SERVER_DAEMON_BIN", testutils::daemon_binary_path())
            .env("JJ_SERVER_DAEMON_IDLE_SECS", "30")
            .env("JJ_SERVER_DAEMON_DIR", dir.path().join(case))
            .env("JJ_SERVER_CACHE_DIR", dir.path().join("cache"))
            .env("JJ_SERVER_DAEMON_CONFIG", dir.path().join("daemon.toml"))
            .env_remove("JJ_SERVER_DAEMON_SOCKET")
            .env_remove("JJ_SERVER_DAEMON_LISTEN")
            .output()
            .expect("run the case in a child process");
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success() && stdout.contains("1 passed"),
            "{case} failed:\n{stdout}\n{stderr}"
        );
        eprint!("{stderr}");
    }
}

/// One case of [`test_reads_retry_directly_when_daemon_dies_or_stops`], which sets the daemon
/// routing environment for it.
#[tokio::test]
#[ignore = "run in a child process by test_reads_retry_directly_when_daemon_dies_or_stops"]
async fn read_retry_case() {
    // Fail rather than pass with nothing tested when the parent did not choose a case.
    let case = std::env::var(CASE_ENV).unwrap_or_else(|_| {
        panic!("{CASE_ENV} is unset: run test_reads_retry_directly_when_daemon_dies_or_stops")
    });
    let state_dir = PathBuf::from(std::env::var("JJ_SERVER_DAEMON_DIR").unwrap());
    let dir = tempfile::tempdir().expect("tempdir");
    let server = testutils::spawn_sqlite_server(&dir.path().join("retry.db")).await;
    let ws = dir.path().join("ws");
    testutils::DaemonSandbox::new()
        .jj_cmd()
        .current_dir(dir.path())
        .args([
            "server",
            "init",
            "--server",
            server.url(),
            ws.to_str().unwrap(),
        ])
        .assert()
        .success();
    let cfg = JjServerConfig::load_from_store(&ws).unwrap();
    let store = JjServerOpHeadsStore::new(cfg.repo_id.clone(), cfg.server_url.clone());
    // `spawn_sqlite_server` forced direct routing; this test routes through its own daemon.
    jj_server_lib::daemon_client::force_direct_routing(false);
    let mut daemons = KillOnDrop(Vec::new());

    if case == "relayed" {
        // A healthy daemon relaying jj-server's own failure is not a daemon failure: the read
        // returns the relayed status instead of retrying directly and marking the daemon down.
        store.get_op_heads_without_reconciliation().await.unwrap();
        daemons.0.push(daemon_pid(&state_dir));
        drop(server);
        let err = store
            .get_op_heads_without_reconciliation()
            .await
            .expect_err("jj-server is down");
        let mut source: Option<&(dyn std::error::Error + 'static)> = Some(&err);
        let relayed = std::iter::from_fn(|| {
            let cur = source?;
            source = cur.source();
            Some(cur)
        })
        .find_map(|e| e.downcast_ref::<tonic::Status>())
        .unwrap_or_else(|| panic!("expected the daemon's relayed status, got: {err:?}"));
        assert_eq!(relayed.code(), tonic::Code::Unavailable, "{relayed:?}");
        // A status from a direct retry would carry its local transport error as `source`.
        assert!(
            std::error::Error::source(relayed).is_none(),
            "the read was retried directly: {relayed:?}"
        );
        eprintln!("relayed: {relayed:?}");
        return;
    }

    // A slice from 1 MiB in, 8 MiB long, so the resumed read must start at its offset plus
    // what was delivered and stop at its end.
    let mid_read = match case.as_str() {
        "file_killed_mid_read" => Some(("-KILL", None)),
        "file_stopped_mid_read" => Some(("-STOP", None)),
        "slice_mid_read" => Some(("-KILL", Some((1 << 20, 8 << 20)))),
        _ => None,
    };
    if let Some((sig, slice)) = mid_read {
        read_file_with_daemon_failing_mid_read(sig, slice, &ws, &state_dir, &mut daemons).await;
        return;
    }
    if case == "list_commits" {
        list_commits_after_daemon_killed(&ws, &state_dir, server.url(), &store, &mut daemons).await;
        return;
    }
    if let Some(object_case) = ObjectCase::parse(&case) {
        object_case
            .run(&ws, &state_dir, server.url(), &mut daemons)
            .await;
        return;
    }

    // ReconcileOpHeads is the first RPC of every command; GetOpHeads is its fallback.
    let (sig, reconcile) = match case.as_str() {
        "killed" => ("-KILL", false),
        "killed_reconcile" => ("-KILL", true),
        "stopped" => ("-STOP", false),
        "stopped_reconcile" => ("-STOP", true),
        other => panic!("unknown case {other}"),
    };
    let read = || async {
        if reconcile {
            store.get_op_heads_with_reconciliation().await
        } else {
            store.get_op_heads_without_reconciliation().await
        }
    };
    let heads = read().await.unwrap();
    let pid = daemon_pid(&state_dir);
    daemons.0.push(pid.clone());

    signal(sig, &pid);
    let start = Instant::now();
    let again = tokio::time::timeout(Duration::from_secs(15), read())
        .await
        .unwrap_or_else(|_| panic!("{case}: read hung"))
        .unwrap_or_else(|err| panic!("{case}: read failed: {err}"));
    let elapsed = start.elapsed();
    assert_eq!(again, heads);
    // A stopped daemon fails the RPC after the 1 s keepalive interval plus the 5 s timeout,
    // which is kept that long so a busy daemon does not fail proxied writes.
    let expected = if sig == "-STOP" {
        Duration::from_secs(5)..Duration::from_secs(8)
    } else {
        Duration::ZERO..Duration::from_secs(1)
    };
    assert!(
        expected.contains(&elapsed),
        "{case}: read took {elapsed:?}, expected {expected:?}"
    );
    eprintln!("{case}: read after daemon {sig} took {elapsed:?}");
}

/// A read of one kind of object right after the daemon was killed.
#[derive(Clone, Copy, Debug)]
enum ObjectCase {
    Commit,
    Tree,
    Symlink,
    File,
}

/// Objects written through the daemon for an [`ObjectCase`].
struct Objects {
    file_id: FileId,
    symlink_id: SymlinkId,
    tree_id: TreeId,
    commit_id: CommitId,
}

const SMALL_FILE: &[u8] = b"small file\n";

impl ObjectCase {
    fn parse(case: &str) -> Option<Self> {
        Some(match case {
            "commit" => Self::Commit,
            "tree" => Self::Tree,
            "symlink" => Self::Symlink,
            "file" => Self::File,
            _ => return None,
        })
    }

    async fn run(self, ws: &Path, state_dir: &Path, server_url: &str, daemons: &mut KillOnDrop) {
        let backend = JjServerBackend::load(&ws.join(".jj/repo/store")).unwrap();
        // The writes go through the daemon, which starts it.
        let objects = write_objects(&backend).await;
        kill_daemon_with_route_cached(state_dir, server_url, daemons).await;

        // Each read is the first after the kill: it fails through the daemon and must retry
        // directly. The daemon is then marked down, so one read per process is tested.
        let read = async {
            match self {
                Self::Commit => {
                    let commit = backend.read_commit(&objects.commit_id).await?;
                    assert_eq!(commit.description, "retry\n");
                }
                Self::Tree => {
                    let tree = backend
                        .read_tree(RepoPath::root(), &objects.tree_id)
                        .await?;
                    let name = RepoPathComponentBuf::new("l").unwrap();
                    assert_eq!(
                        tree.value(&name),
                        Some(&TreeValue::Symlink(objects.symlink_id.clone()))
                    );
                }
                Self::Symlink => {
                    let target = backend.read_symlink(path("l"), &objects.symlink_id).await?;
                    assert_eq!(target, "target");
                }
                Self::File => {
                    let content =
                        read_whole_file(&backend, &objects.file_id, SMALL_FILE.len()).await?;
                    assert_eq!(content, SMALL_FILE);
                }
            }
            Ok::<_, jj_lib::backend::BackendError>(())
        };
        tokio::time::timeout(Duration::from_secs(15), read)
            .await
            .unwrap_or_else(|_| panic!("{self:?}: read hung"))
            .unwrap_or_else(|err| panic!("{self:?}: read failed: {err}"));
    }
}

fn path(name: &str) -> &RepoPath {
    RepoPath::from_internal_string(name).unwrap()
}

async fn write_objects(backend: &JjServerBackend) -> Objects {
    let file_id = backend
        .write_file(
            path("f"),
            &mut futures::io::Cursor::new(SMALL_FILE.to_vec()),
        )
        .await
        .unwrap();
    let symlink_id = backend.write_symlink(path("l"), "target").await.unwrap();
    let tree = Tree::from_sorted_entries(vec![
        (
            RepoPathComponentBuf::new("f").unwrap(),
            TreeValue::File {
                id: file_id.clone(),
                executable: false,
                copy_id: CopyId::placeholder(),
            },
        ),
        (
            RepoPathComponentBuf::new("l").unwrap(),
            TreeValue::Symlink(symlink_id.clone()),
        ),
    ]);
    let tree_id = backend.write_tree(RepoPath::root(), &tree).await.unwrap();
    let signature = Signature {
        name: "Retry Tester".to_string(),
        email: "retry@example.com".to_string(),
        timestamp: Timestamp {
            timestamp: MillisSinceEpoch(1_730_000_000_000),
            tz_offset: 0,
        },
    };
    let commit = Commit {
        parents: vec![backend.root_commit_id().clone()],
        predecessors: vec![],
        root_tree: Merge::resolved(tree_id.clone()),
        conflict_labels: Merge::resolved(String::new()),
        change_id: ChangeId::from_bytes(&[0x42; 16]),
        description: "retry\n".to_string(),
        author: signature.clone(),
        committer: signature,
        secure_sig: None,
    };
    let (commit_id, _) = backend.write_commit(commit, None).await.unwrap();
    Objects {
        file_id,
        symlink_id,
        tree_id,
        commit_id,
    }
}

/// Reads a file of `size` bytes whole, so the read checks it against its id.
async fn read_whole_file(
    backend: &JjServerBackend,
    id: &FileId,
    size: usize,
) -> Result<Vec<u8>, jj_lib::backend::BackendError> {
    let mut chunks = backend
        .read_file_range(path("f"), id, 0, None, Some(size as u64))
        .await?;
    let mut content = Vec::with_capacity(size);
    while let Some(chunk) = chunks.next().await {
        content.extend_from_slice(&chunk?);
    }
    Ok(content)
}

/// Kills the daemon right after a client re-verified the cached route to it, so the next RPC
/// takes the dead daemon's cached connection (for 2 s) instead of starting a new daemon.
async fn kill_daemon_with_route_cached(
    state_dir: &Path,
    server_url: &str,
    daemons: &mut KillOnDrop,
) {
    jj_server_lib::util::connect_backend_client(server_url)
        .await
        .unwrap();
    let pid = daemon_pid(state_dir);
    daemons.0.push(pid.clone());
    signal("-KILL", &pid);
}

/// A file read through the daemon that fails (`-KILL`) or stops answering (`-STOP`) after the
/// first chunk reached the caller resumes directly and returns the whole, checked file, or the
/// `(offset, length)` slice of it.
async fn read_file_with_daemon_failing_mid_read(
    sig: &str,
    slice: Option<(u64, u64)>,
    ws: &Path,
    state_dir: &Path,
    daemons: &mut KillOnDrop,
) {
    let backend = JjServerBackend::load(&ws.join(".jj/repo/store")).unwrap();
    // Far more than the HTTP/2 windows and the read-ahead hold, so most of it is still to come
    // when the daemon fails.
    let big: Vec<u8> = (0..16u32 << 20)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8)
        .collect();
    let id = backend
        .write_file(path("f"), &mut futures::io::Cursor::new(big.clone()))
        .await
        .unwrap();
    let (offset, length) = slice.map_or((0, None), |(offset, length)| (offset, Some(length)));
    let expected = match slice {
        Some((offset, length)) => &big[offset as usize..(offset + length) as usize],
        None => &big[..],
    };
    let read = async {
        let mut chunks = backend
            .read_file_range(path("f"), &id, offset, length, Some(big.len() as u64))
            .await?;
        let mut content = chunks.next().await.expect("a first chunk")?;
        assert!(content.len() < expected.len(), "{} bytes", content.len());
        let pid = daemon_pid(state_dir);
        daemons.0.push(pid.clone());
        signal(sig, &pid);
        while let Some(chunk) = chunks.next().await {
            content.extend_from_slice(&chunk?);
        }
        Ok::<_, jj_lib::backend::BackendError>(content)
    };
    let start = Instant::now();
    let content = tokio::time::timeout(Duration::from_secs(15), read)
        .await
        .unwrap_or_else(|_| panic!("{sig}: read hung"))
        .unwrap_or_else(|err| panic!("{sig}: read failed: {err}"));
    assert!(
        content == expected,
        "{sig}: read {} bytes, not the {} bytes at {offset}",
        content.len(),
        expected.len()
    );
    eprintln!(
        "{sig} mid-read: {} bytes at {offset} read in {:?}",
        expected.len(),
        start.elapsed()
    );
}

/// The project commit sync (`ListCommits`) of an index load retries directly when the daemon
/// died: a commit written since the last sync is indexed. Without the retry the sync fails, the
/// load keeps the local index with a warning, and the commit is missing.
async fn list_commits_after_daemon_killed(
    ws: &Path,
    state_dir: &Path,
    server_url: &str,
    op_heads: &JjServerOpHeadsStore,
    daemons: &mut KillOnDrop,
) {
    use jj_lib::index_store::IndexStore as _;

    let settings = jj_lib::settings::UserSettings::from_config_and_home_dir(
        jj_lib::config::StackedConfig::with_defaults(),
        None,
    )
    .unwrap();
    let repo = ws.join(".jj/repo");
    let backend = JjServerBackend::load(&repo.join("store")).unwrap();
    let signer = jj_lib::signing_factory::signer_from_settings(&settings).unwrap();
    let store = jj_lib::store::Store::new(
        Box::new(JjServerBackend::load(&repo.join("store")).unwrap()),
        signer,
        settings.merge_options().unwrap(),
    );
    let op_store: std::sync::Arc<dyn jj_lib::op_store::OpStore> = std::sync::Arc::new(
        jj_server_lib::op_store::JjServerOpStore::load(&repo.join("store")).unwrap(),
    );
    let op_id = op_heads
        .get_op_heads_without_reconciliation()
        .await
        .unwrap()
        .remove(0);
    let op_data = op_store.read_operation(&op_id).await.unwrap();
    let op = jj_lib::operation::Operation::new(op_store, op_id, op_data);
    let index_store =
        jj_server_lib::index_store::JjServerIndexStore::load(&settings, &repo.join("index"))
            .unwrap();
    // Through the daemon, which the writes below start.
    let objects = write_objects(&backend).await;
    index_store.get_index_at_op(&op, &store).await.unwrap();
    let mut later = backend.read_commit(&objects.commit_id).await.unwrap();
    later.description = "written after the first sync\n".to_string();
    let (later_id, _) = backend.write_commit(later, None).await.unwrap();

    kill_daemon_with_route_cached(state_dir, server_url, daemons).await;
    let index = tokio::time::timeout(
        Duration::from_secs(15),
        index_store.get_index_at_op(&op, &store),
    )
    .await
    .expect("index load hung")
    .unwrap();
    assert!(
        index.as_index().has_id(&later_id).await.unwrap(),
        "the commit written after the first sync is not indexed: ListCommits did not retry"
    );
}
