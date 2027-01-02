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

/// The daemon keepalive timeout in the cases, instead of the production 5 s.
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(1);

/// Runs one case of [`read_retry_case`] in a child process with the daemon routing environment.
/// Each case is its own test, so the runner can run them in parallel.
fn run_read_retry_case(case: &str) {
    let dir = tempfile::tempdir().expect("tempdir");
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["read_retry_case", "--exact", "--ignored", "--nocapture"])
        .env(CASE_ENV, case)
        .env("JJ_SERVER_USE_DAEMON", "1")
        .env("JJ_SERVER_DAEMON_BIN", testutils::daemon_binary_path())
        .env("JJ_SERVER_DAEMON_IDLE_SECS", "30")
        .env("JJ_SERVER_DAEMON_DIR", dir.path().join("daemon"))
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

/// Reads through jj-server-daemon recover directly when the daemon dies or stops, one test per
/// case of [`read_retry_case`].
mod test_reads_retry_directly_when_daemon_dies_or_stops {
    macro_rules! cases {
        ($($case:ident),* $(,)?) => {
            $(
                #[test]
                fn $case() {
                    super::run_read_retry_case(stringify!($case));
                }
            )*
        };
    }

    cases!(
        killed,
        killed_reconcile,
        stopped,
        stopped_reconcile,
        relayed,
        commit,
        tree,
        symlink,
        file,
        file_killed_mid_read,
        file_stopped_mid_read,
        slice_mid_read,
        list_commits,
        write_stopped,
        deadline,
        over_limit,
        slice_trailers,
    );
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
    jj_server_lib::daemon_client::set_daemon_keepalive_timeout_for_tests(KEEPALIVE_TIMEOUT);
    let mut daemons = KillOnDrop(Vec::new());
    // These cases talk to their own fake jj-server only.
    match case.as_str() {
        "slice_trailers" => {
            return slice_with_daemon_killed_before_trailers(&state_dir, &mut daemons).await;
        }
        "deadline" => return deadline_through_daemon_keeps_it(&mut daemons).await,
        "over_limit" => return over_limit_through_daemon_keeps_it(&mut daemons).await,
        _ => {}
    }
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
    if case == "write_stopped" {
        write_with_daemon_stopped(&state_dir, &store, &mut daemons).await;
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
    // A stopped daemon fails the RPC after the 1 s keepalive interval plus the keepalive
    // timeout (5 s in production, so that a busy daemon does not fail proxied writes).
    let expected = if sig == "-STOP" {
        KEEPALIVE_TIMEOUT..KEEPALIVE_TIMEOUT + Duration::from_secs(3)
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

/// A write through a daemon that stopped answering fails and is not retried, since its outcome is
/// unknown, but it marks the daemon unavailable: the next call goes directly, even once the
/// daemon answers again.
async fn write_with_daemon_stopped(
    state_dir: &Path,
    store: &JjServerOpHeadsStore,
    daemons: &mut KillOnDrop,
) {
    use jj_lib::op_heads_store::OpHeadsStore as _;

    let (url, upstream) = fake_upstream::serve(Vec::new()).await;
    // Through the daemon, which this read starts.
    let heads = store.get_op_heads_without_reconciliation().await.unwrap();
    let pid = daemon_pid(state_dir);
    daemons.0.push(pid.clone());
    read_symlink(&url, 1, None).await.unwrap();
    signal("-STOP", &pid);

    tokio::time::timeout(
        Duration::from_secs(15),
        store.update_op_heads(&heads, &heads[0]),
    )
    .await
    .expect("write hung")
    .expect_err("a write through the stopped daemon fails");

    // A call through the resumed daemon would reach jj-server on the daemon's connection.
    signal("-CONT", &pid);
    read_symlink(&url, 2, None).await.unwrap();
    jj_server_lib::daemon_client::force_direct_routing(true);
    read_symlink(&url, 3, None).await.unwrap();
    jj_server_lib::daemon_client::force_direct_routing(false);

    // The daemon forwards every call on its one connection to jj-server; direct calls share
    // another, the client's pooled one.
    let peers = upstream.symlink_peers.lock().unwrap().clone();
    assert_eq!(peers.len(), 3, "{peers:?}");
    assert_ne!(
        peers[2], peers[0],
        "the first call went directly: {peers:?}"
    );
    assert_eq!(
        peers[1], peers[2],
        "the call after the failed write went through the daemon: {peers:?}"
    );
}

/// Reads symlink `[id; 20]` from the jj-server at `url` on the shared runtime, as the backend's
/// own calls, where the route to the daemon is cached.
#[allow(clippy::result_large_err)]
async fn read_symlink(
    url: &str,
    id: u8,
    timeout: Option<Duration>,
) -> Result<tonic::Response<jj_server_common::backend::ReadSymlinkResponse>, tonic::Status> {
    let url = url.to_owned();
    let call = async move {
        let mut client = jj_server_lib::util::connect_backend_client(url).await?;
        let mut req = tonic::Request::new(jj_server_common::backend::ReadSymlinkRequest {
            project_id: "read-retry".to_owned(),
            symlink_id: vec![id; 20],
            path: String::new(),
        });
        if let Some(timeout) = timeout {
            req.set_timeout(timeout);
        }
        Ok(client.read_symlink(req).await)
    };
    jj_server_lib::util::run_on_tokio(call).await.unwrap()
}

/// A call whose own deadline expires while a healthy daemon waits on a slow jj-server fails, but
/// does not mark the daemon unavailable: the next call still goes through it.
async fn deadline_through_daemon_keeps_it(daemons: &mut KillOnDrop) {
    let (url, upstream) = fake_upstream::serve(Vec::new()).await;
    // Through the daemon, which this call starts.
    read_symlink(&url, 1, None).await.unwrap();
    daemons.0.push(daemon_pid(&PathBuf::from(
        std::env::var("JJ_SERVER_DAEMON_DIR").unwrap(),
    )));

    let status = read_symlink(
        &url,
        fake_upstream::SLOW_SYMLINK_ID,
        Some(Duration::from_millis(300)),
    )
    .await
    .expect_err("the call outlives its deadline");
    // The client's own timer fired. tonic turns its `TimeoutExpired` into a bare `Cancelled`
    // status with no source; one the daemon sent back would carry the response's metadata.
    assert_eq!(status.code(), tonic::Code::Cancelled, "{status:?}");
    assert!(
        status.metadata().is_empty(),
        "the daemon, not the client's timer, ended the call: {status:?}"
    );
    read_symlink(&url, 2, None).await.unwrap();
    jj_server_lib::daemon_client::force_direct_routing(true);
    read_symlink(&url, 3, None).await.unwrap();
    jj_server_lib::daemon_client::force_direct_routing(false);

    // The daemon forwards every call on its one connection to jj-server; direct calls share
    // another, the client's pooled one.
    let peers = upstream.symlink_peers.lock().unwrap().clone();
    assert_eq!(peers.len(), 4, "{peers:?}");
    assert_ne!(
        peers[3], peers[0],
        "the first call went directly: {peers:?}"
    );
    assert!(
        peers[..3].iter().all(|peer| *peer == peers[0]),
        "the call after the expired deadline went directly: {peers:?}"
    );
}

/// A request over the client's message size limit fails before it reaches the daemon, so it does
/// not mark the daemon unavailable: the next call still goes through it.
async fn over_limit_through_daemon_keeps_it(daemons: &mut KillOnDrop) {
    let (url, upstream) = fake_upstream::serve(Vec::new()).await;
    // Through the daemon, which this call starts.
    read_symlink(&url, 1, None).await.unwrap();
    daemons.0.push(daemon_pid(&PathBuf::from(
        std::env::var("JJ_SERVER_DAEMON_DIR").unwrap(),
    )));

    let write = {
        let url = url.clone();
        async move {
            let mut client = jj_server_lib::util::connect_backend_client(url).await?;
            let req = jj_server_common::backend::WriteSymlinkRequest {
                project_id: "read-retry".to_owned(),
                target: "x".repeat(jj_server_common::MAX_GRPC_MESSAGE_BYTES + 1),
                ..Default::default()
            };
            Ok(client.write_symlink(req).await)
        }
    };
    jj_server_lib::util::run_on_tokio(write)
        .await
        .unwrap()
        .expect_err("the request is over the limit");
    read_symlink(&url, 2, None).await.unwrap();
    jj_server_lib::daemon_client::force_direct_routing(true);
    read_symlink(&url, 3, None).await.unwrap();
    jj_server_lib::daemon_client::force_direct_routing(false);

    let peers = upstream.symlink_peers.lock().unwrap().clone();
    assert_eq!(peers.len(), 3, "{peers:?}");
    assert_ne!(
        peers[2], peers[0],
        "the first call went directly: {peers:?}"
    );
    assert_eq!(
        peers[1], peers[0],
        "the call after the request over the limit went directly: {peers:?}"
    );
}

/// A ranged read through the daemon whose last byte reached the caller succeeds when the daemon
/// dies before the call's trailers came: the data is complete.
async fn slice_with_daemon_killed_before_trailers(state_dir: &Path, daemons: &mut KillOnDrop) {
    let file: Vec<u8> = (0..=255u8).cycle().take(4096).collect();
    let (url, upstream) = fake_upstream::serve(file.clone()).await;
    let backend = JjServerBackend::from_config(JjServerConfig {
        server_url: url.clone(),
        repo_id: "held-trailers".to_owned(),
        project_id: None,
    });
    let (offset, length) = (100, 1000);
    let id = FileId::new(vec![0x11; 20]);
    let read = async {
        let mut chunks = backend
            .read_file_range(path("f"), &id, offset as u64, Some(length as u64), None)
            .await?;
        let mut content = Vec::new();
        while content.len() < length {
            content.extend_from_slice(&chunks.next().await.expect("the rest of the range")?);
        }
        let pid = daemon_pid(state_dir);
        daemons.0.push(pid.clone());
        signal("-KILL", &pid);
        while let Some(chunk) = chunks.next().await {
            content.extend_from_slice(&chunk?);
        }
        Ok::<_, jj_lib::backend::BackendError>(content)
    };
    let content = tokio::time::timeout(Duration::from_secs(15), read)
        .await
        .expect("read hung")
        .unwrap_or_else(|err| panic!("read failed: {err}"));
    assert!(
        content == file[offset..offset + length],
        "read {} bytes",
        content.len()
    );

    // The daemon's failure marked it unavailable: the next call goes directly, neither to the
    // dead daemon nor to another one.
    read_symlink(&url, 1, None)
        .await
        .unwrap_or_else(|status| panic!("the call after the daemon died went to it: {status:?}"));
    jj_server_lib::daemon_client::force_direct_routing(true);
    read_symlink(&url, 2, None).await.unwrap();
    jj_server_lib::daemon_client::force_direct_routing(false);
    let peers = upstream.symlink_peers.lock().unwrap().clone();
    assert_eq!(
        peers[0], peers[1],
        "the call after the daemon died went through a daemon: {peers:?}"
    );
}

/// A jj-server that misbehaves on purpose. `ReadFile` sends the range and then never ends the
/// call, so the daemon, which passes a ranged read through, has sent the whole range but not the
/// call's trailers. `ReadSymlink` answers [`SLOW_SYMLINK_ID`] only after a long delay, and records
/// the peer address of every call.
mod fake_upstream {
    use std::net::SocketAddr;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use futures::StreamExt as _;
    use jj_server_common::backend::backend_service_server::{BackendService, BackendServiceServer};
    use jj_server_common::backend::*;
    use tonic::{Request, Response, Status, Streaming};

    /// The byte a symlink id is made of to make `ReadSymlink` slow.
    pub const SLOW_SYMLINK_ID: u8 = 0x5e;

    pub struct Upstream {
        file: Vec<u8>,
        pub symlink_peers: Mutex<Vec<Option<SocketAddr>>>,
    }

    /// Serves `file` for every file id; returns the URL and the server.
    pub async fn serve(file: Vec<u8>) -> (String, Arc<Upstream>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let upstream = Arc::new(Upstream {
            file,
            symlink_peers: Mutex::default(),
        });
        let incoming =
            tonic::transport::server::TcpIncoming::from_listener(listener, true, None).unwrap();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(BackendServiceServer::from_arc(Arc::clone(&upstream)))
                .serve_with_incoming(incoming),
        );
        (format!("http://{addr}"), upstream)
    }

    #[allow(clippy::result_large_err)]
    fn unused<T>() -> Result<Response<T>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }

    #[tonic::async_trait]
    impl BackendService for Upstream {
        type ReadFileStream =
            Pin<Box<dyn futures::Stream<Item = Result<ReadFileResponse, Status>> + Send>>;
        async fn read_file(
            &self,
            req: Request<ReadFileRequest>,
        ) -> Result<Response<Self::ReadFileStream>, Status> {
            let req = req.into_inner();
            let start = req.offset as usize;
            let chunk = self.file[start..start + req.max_bytes as usize].to_vec();
            let data = futures::stream::iter([Ok(ReadFileResponse { chunk })]);
            Ok(Response::new(
                data.chain(futures::stream::pending()).boxed(),
            ))
        }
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
            _: Request<ReadTreeRequest>,
        ) -> Result<Response<ReadTreeResponse>, Status> {
            unused()
        }
        async fn write_tree(
            &self,
            _: Request<WriteTreeRequest>,
        ) -> Result<Response<WriteTreeResponse>, Status> {
            unused()
        }
        async fn write_file(
            &self,
            _: Request<WriteFileRequest>,
        ) -> Result<Response<WriteFileResponse>, Status> {
            unused()
        }
        async fn read_symlink(
            &self,
            req: Request<ReadSymlinkRequest>,
        ) -> Result<Response<ReadSymlinkResponse>, Status> {
            self.symlink_peers.lock().unwrap().push(req.remote_addr());
            if req.get_ref().symlink_id == [SLOW_SYMLINK_ID; 20] {
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
            Ok(Response::new(ReadSymlinkResponse {
                target: "target".to_owned(),
            }))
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
        async fn write_file_stream(
            &self,
            _: Request<Streaming<WriteFileChunk>>,
        ) -> Result<Response<WriteFileResponse>, Status> {
            unused()
        }
    }
}
