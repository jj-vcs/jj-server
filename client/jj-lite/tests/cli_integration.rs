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

use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use jj_client_common::ipc::{
    SyncRequest, SyncResponse, VfsControlRequest, VfsControlResponse, WireChangeEntry,
};
use jj_client_common::test_support::{isolated_temp_root, RealServerProcess};
use jj_client_common::tree::{
    apply_changes_to_dir, hash_workspace_git_tree_sha1, EMPTY_TREE_SHA1_HEX,
};
use jj_client_common::workspace::WorkspaceMeta;
use jj_lite::commands::parse::SUPPORTED_COMMANDS;
use jj_lite::ServerSubcommands;
use jjserver_proto::jjserver::v1::workspaces_client::WorkspacesClient;
use jjserver_proto::jjserver::v1::workspaces_server::{Workspaces, WorkspacesServer};
use jjserver_proto::jjserver::v1::{
    ChangeEntry, ChangeKind, CheckoutRequest, CheckoutResponse, CloseWorkspaceRequest,
    CloseWorkspaceResponse, OpenWorkspaceRequest, OpenWorkspaceResponse, QueryRequest,
    QueryResponse, ReadBlobRequest, ReadBlobResponse, ReadTreeRequest, ReadTreeResponse,
    RunActionsRequest, RunActionsResponse, WriteChangesRequest, WriteChangesResponse,
};
use tempfile::{Builder, TempDir};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, UnixListener};
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

fn test_actor_token() -> String {
    std::env::var("JJ_SERVER_ACTOR_TOKEN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "placeholder".to_string())
}

struct CliTestEnv {
    _server: RealServerProcess,
    _tmp: TempDir,
    ws_dir: PathBuf,
    grpc_url: String,
    workspace_id: String,
    actor_token: String,
    next_seq: AtomicI64,
}

impl CliTestEnv {
    async fn setup() -> Self {
        static TEST_TOKEN_ONCE: std::sync::Once = std::sync::Once::new();
        TEST_TOKEN_ONCE.call_once(|| {
            if std::env::var_os("JJ_SERVER_ACTOR_TOKEN").is_none() {
                std::env::set_var("JJ_SERVER_ACTOR_TOKEN", "placeholder");
            }
        });
        let actor_token = test_actor_token();
        let server = RealServerProcess::spawn().expect("spawn RealServerProcess");
        let tmp = Builder::new()
            .prefix("jjs-")
            .tempdir_in(isolated_temp_root())
            .expect("create isolated temp dir");
        let ws_dir = tmp.path().join("workspace");
        fs::create_dir_all(&ws_dir).expect("create workspace dir");
        let sock_path = tmp.path().join("sync.sock");

        let open_resp = jj_lite::rpc::open_workspace(
            &server.grpc_url,
            OpenWorkspaceRequest {
                project_id: "test-proj".into(),
                repo_id: "test-repo".into(),
                name: "default".into(),
                base_commit_id: String::new(),
            },
        )
        .await
        .expect("OpenWorkspace against real jj-server");

        let meta = WorkspaceMeta {
            server_url: server.grpc_url.clone(),
            project_id: "test-proj".into(),
            repo_id: "test-repo".into(),
            workspace_id: open_resp.workspace_id.clone(),
            workspace_dir: ws_dir.to_string_lossy().into_owned(),
            sync_sock: sock_path.to_string_lossy().into_owned(),
            mount_control_socket: None,
            wc_commit_id: open_resp.wc_commit_id,
            wc_change_id: open_resp.wc_change_id,
            operation_id: open_resp.operation_id,
            tree_id: open_resp.tree_id,
        };
        meta.save(&ws_dir).expect("save WorkspaceMeta");

        Self {
            grpc_url: server.grpc_url.clone(),
            workspace_id: open_resp.workspace_id,
            actor_token,
            _server: server,
            _tmp: tmp,
            ws_dir,
            next_seq: AtomicI64::new(1),
        }
    }

    /// Writes a file locally in `/workspace` and streams the corresponding `WriteChanges` entry
    /// to `jj-server` (mirroring `jj-sync` streaming).
    async fn write_file_and_stream(&self, rel_path: &str, content: &[u8]) -> i64 {
        let dst = self.ws_dir.join(rel_path);
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(&dst, content).unwrap();

        let seq = self.next_seq.fetch_add(1, Ordering::SeqCst);
        let svc = jj_lite::rpc::authed_channel(&self.grpc_url).await.unwrap();
        let mut client = WorkspacesClient::new(svc);
        let resp = client
            .write_changes(WriteChangesRequest {
                workspace_id: self.workspace_id.clone(),
                first_seq: seq,
                changes: vec![ChangeEntry {
                    path: rel_path.into(),
                    kind: ChangeKind::File as i32,
                    content: content.to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq,
                }],
            })
            .await
            .expect("WriteChanges succeeds")
            .into_inner();
        assert_eq!(resp.applied_seq, seq);
        seq
    }

    fn run_jj(&self, args: &[&str]) -> Output {
        self.run_jj_in_dir(&self.ws_dir, args)
    }

    fn run_jj_in_dir(&self, current_dir: &Path, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_jj-lite"))
            .args(args)
            .current_dir(current_dir)
            .env("JJ_SERVER_ACTOR_TOKEN", &self.actor_token)
            .env_remove("JJ_SERVER_URL")
            .env_remove("JJ_SERVER_WORKSPACE_ID")
            .env_remove("JJ_SERVER_SYNC_SOCK")
            .env_remove("JJ_SERVER_VFS_SOCKET")
            .env_remove("JJ_SERVER_TOKEN")
            .env_remove("JJ_SERVER_COMMIT_TOKEN")
            .output()
            .expect("spawn compiled jj binary")
    }
}

fn stdout_str(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn stderr_str(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

fn assert_ok<'a>(out: &'a Output, ctx: &str) -> String {
    assert_eq!(
        out.status.code(),
        Some(0),
        "{ctx} failed with status {:?}\nstdout:\n{}\nstderr:\n{}",
        out.status.code(),
        stdout_str(out),
        stderr_str(out)
    );
    stdout_str(out)
}

fn parse_show_field(show_output: &str, prefix: &str) -> String {
    show_output
        .lines()
        .find_map(|line| line.strip_prefix(prefix).map(|v| v.trim().to_string()))
        .unwrap_or_else(|| panic!("missing field {prefix:?} in show output:\n{show_output}"))
}

#[derive(Clone, Default)]
struct MinSeqRecordingServer {
    query_min_seqs: Arc<Mutex<Vec<i64>>>,
    action_min_seqs: Arc<Mutex<Vec<i64>>>,
}

#[tonic::async_trait]
impl Workspaces for MinSeqRecordingServer {
    async fn open_workspace(
        &self,
        _req: Request<OpenWorkspaceRequest>,
    ) -> Result<Response<OpenWorkspaceResponse>, Status> {
        Ok(Response::new(OpenWorkspaceResponse::default()))
    }

    async fn write_changes(
        &self,
        _req: Request<WriteChangesRequest>,
    ) -> Result<Response<WriteChangesResponse>, Status> {
        Ok(Response::new(WriteChangesResponse::default()))
    }

    async fn run_actions(
        &self,
        req: Request<RunActionsRequest>,
    ) -> Result<Response<RunActionsResponse>, Status> {
        let inner = req.into_inner();
        self.action_min_seqs.lock().unwrap().push(inner.min_seq);
        Ok(Response::new(RunActionsResponse {
            wc_commit_id: "2".repeat(40),
            wc_change_id: "m".repeat(32),
            operation_id: "b".repeat(32),
            output: "Described working copy".into(),
            conflicted_paths: vec![],
            working_copy_changes: vec![ChangeEntry {
                path: "from_server.txt".into(),
                kind: ChangeKind::File as i32,
                content: b"applied via sync socket\n".to_vec(),
                symlink_target: String::new(),
                executable: false,
                seq: 0,
            }],
            created_commit_id: String::new(),
            touched_commit_ids: vec!["2".repeat(40)],
        }))
    }

    async fn query(&self, req: Request<QueryRequest>) -> Result<Response<QueryResponse>, Status> {
        let inner = req.into_inner();
        self.query_min_seqs.lock().unwrap().push(inner.min_seq);
        Ok(Response::new(QueryResponse {
            output: "The working copy has no changes.\n".into(),
            exit_code: 0,
            wc_commit_id: "1".repeat(40),
            operation_id: "a".repeat(32),
            resolved_commit_ids: vec!["1".repeat(40)],
            truncated: false,
        }))
    }

    async fn checkout(
        &self,
        _req: Request<CheckoutRequest>,
    ) -> Result<Response<CheckoutResponse>, Status> {
        Ok(Response::new(CheckoutResponse::default()))
    }

    async fn close_workspace(
        &self,
        _req: Request<CloseWorkspaceRequest>,
    ) -> Result<Response<CloseWorkspaceResponse>, Status> {
        Ok(Response::new(CloseWorkspaceResponse { closed: true }))
    }

    async fn read_tree(
        &self,
        _req: Request<ReadTreeRequest>,
    ) -> Result<Response<ReadTreeResponse>, Status> {
        Err(Status::unimplemented("read_tree not mocked"))
    }

    type ReadBlobStream = std::pin::Pin<
        Box<
            dyn tonic::codegen::tokio_stream::Stream<Item = Result<ReadBlobResponse, Status>>
                + Send
                + 'static,
        >,
    >;

    async fn read_blob(
        &self,
        _req: Request<ReadBlobRequest>,
    ) -> Result<Response<Self::ReadBlobStream>, Status> {
        Err(Status::unimplemented("read_blob not mocked"))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_min_seq_propagation_and_apply_via_mock_unix_socket() {
    let tmp = Builder::new()
        .prefix("jjs-ipc-")
        .tempdir_in(isolated_temp_root())
        .unwrap();
    let ws_dir = tmp.path().join("workspace");
    fs::create_dir_all(&ws_dir).unwrap();
    let sock_path = tmp.path().join("sync.sock");

    let recorder = MinSeqRecordingServer::default();
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = tcp.local_addr().unwrap();
    let incoming = TcpIncoming::from_listener(tcp, true, None).unwrap();
    let rec_clone = recorder.clone();
    let grpc_task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(WorkspacesServer::new(rec_clone))
            .serve_with_incoming(incoming)
            .await;
    });

    let meta = WorkspaceMeta {
        server_url: format!("http://{grpc_addr}"),
        project_id: "p".into(),
        repo_id: "r".into(),
        workspace_id: "r/default".into(),
        workspace_dir: ws_dir.to_string_lossy().into_owned(),
        sync_sock: sock_path.to_string_lossy().into_owned(),
        mount_control_socket: None,
        wc_commit_id: "0".repeat(40),
        wc_change_id: "z".repeat(32),
        operation_id: "0".repeat(32),
        tree_id: EMPTY_TREE_SHA1_HEX.into(),
    };
    meta.save(&ws_dir).unwrap();

    let applied_wire: Arc<Mutex<Vec<WireChangeEntry>>> = Arc::new(Mutex::new(Vec::new()));
    let applied_clone = applied_wire.clone();
    let ws_for_sock = ws_dir.clone();
    let unix_listener = UnixListener::bind(&sock_path).unwrap();
    let sock_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = unix_listener.accept().await else {
                break;
            };
            let (rd, mut wr) = stream.into_split();
            let mut reader = BufReader::new(rd);
            let mut line = String::new();
            if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                continue;
            }
            let req: SyncRequest = serde_json::from_str(&line).unwrap();
            let resp = match req {
                SyncRequest::Flush => SyncResponse::ok(77),
                SyncRequest::Apply { changes } => {
                    applied_clone.lock().unwrap().extend(changes.clone());
                    let decoded: Vec<ChangeEntry> = changes
                        .into_iter()
                        .map(|w| ChangeEntry::try_from(w).unwrap())
                        .collect();
                    apply_changes_to_dir(&ws_for_sock, &decoded).unwrap();
                    SyncResponse::ok(77)
                }
                _ => SyncResponse::ok(77),
            };
            let mut out = serde_json::to_vec(&resp).unwrap();
            out.push(b'\n');
            let _ = wr.write_all(&out).await;
        }
    });

    // 1. Read command (`status`) flushes sync socket and propagates `min_seq = 77` to `Query`.
    let out_q = Command::new(env!("CARGO_BIN_EXE_jj-lite"))
        .args(["status"])
        .current_dir(&ws_dir)
        .env("JJ_SERVER_ACTOR_TOKEN", "cli-test-token")
        .env_remove("JJ_SERVER_URL")
        .env_remove("JJ_SERVER_WORKSPACE_ID")
        .env_remove("JJ_SERVER_SYNC_SOCK")
        .output()
        .unwrap();
    assert_ok(&out_q, "jj status with mock sync socket");
    assert_eq!(recorder.query_min_seqs.lock().unwrap().as_slice(), &[77]);

    // 2. Write command (`describe -m`) flushes `min_seq = 77` to `RunActions` AND routes
    //    `working_copy_changes` through `SyncRequest::Apply` on `sync.sock`.
    let out_w = Command::new(env!("CARGO_BIN_EXE_jj-lite"))
        .args(["describe", "-m", "test min_seq and apply"])
        .current_dir(&ws_dir)
        .env("JJ_SERVER_ACTOR_TOKEN", "cli-test-token")
        .env_remove("JJ_SERVER_URL")
        .env_remove("JJ_SERVER_WORKSPACE_ID")
        .env_remove("JJ_SERVER_SYNC_SOCK")
        .output()
        .unwrap();
    let w_stdout = assert_ok(&out_w, "jj describe with mock sync socket");
    assert_eq!(w_stdout, "Described working copy\n");
    assert_eq!(recorder.action_min_seqs.lock().unwrap().as_slice(), &[77]);
    assert_eq!(
        fs::read_to_string(ws_dir.join("from_server.txt")).unwrap(),
        "applied via sync socket\n"
    );
    assert_eq!(applied_wire.lock().unwrap().len(), 1);
    assert_eq!(applied_wire.lock().unwrap()[0].path, "from_server.txt");

    let updated_meta = WorkspaceMeta::load(&ws_dir).unwrap();
    assert_eq!(updated_meta.wc_commit_id, "2".repeat(40));
    assert_eq!(updated_meta.wc_change_id, "m".repeat(32));
    assert_eq!(updated_meta.operation_id, "b".repeat(32));
    assert_eq!(
        updated_meta.tree_id,
        hash_workspace_git_tree_sha1(&ws_dir, true).unwrap()
    );

    sock_task.abort();
    grpc_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires JJ_SERVER_BIN"]
async fn all_supported_read_and_write_commands_and_wc_mutations_against_real_server() {
    let env = CliTestEnv::setup().await;

    // 1. `status` (and alias `st` + global flags before/after subcommand).
    let st_empty = assert_ok(
        &env.run_jj_in_dir(
            env._tmp.path(),
            &[
                "-R",
                env.ws_dir.to_str().unwrap(),
                "--no-pager",
                "status",
                "--color=never",
            ],
        ),
        "initial jj status with -R",
    );
    assert!(st_empty.contains("The working copy has no changes."));

    // Write two files and stream to real jj-server.
    env.write_file_and_stream("README.md", b"# JJ Server\n")
        .await;
    env.write_file_and_stream("shop/currency.py", b"USD = 1\n")
        .await;

    let st_dirty = assert_ok(&env.run_jj(&["st"]), "jj st after writes");
    assert!(st_dirty.contains("A README.md"));
    assert!(st_dirty.contains("A shop/currency.py"));

    // 2. `diff` and `diff --name-only`.
    let diff_full = assert_ok(
        &env.run_jj(&["diff", "--stat", "--summary", "--git"]),
        "jj diff",
    );
    assert!(diff_full.contains("README.md"));
    assert!(diff_full.contains("shop/currency.py"));

    let diff_names = assert_ok(&env.run_jj(&["diff", "--name-only"]), "jj diff --name-only");
    assert_eq!(diff_names, "README.md\nshop/currency.py\n");

    // 3. `describe -m` (multiple `-m` flags joined with "\n\n").
    let desc_out = assert_ok(
        &env.run_jj(&["describe", "-m", "feat: seed shop", "-m", "Includes README"]),
        "jj describe -m",
    );
    assert!(desc_out.contains("described commit") || desc_out.contains("feat: seed shop"));

    // 4. `show` (default `@` and `-r @`).
    let show_wc = assert_ok(&env.run_jj(&["show"]), "jj show");
    assert!(show_wc.contains("feat: seed shop"));
    assert!(show_wc.contains("Includes README"));
    let expected_tree = hash_workspace_git_tree_sha1(&env.ws_dir, true).unwrap();
    assert_eq!(parse_show_field(&show_wc, "Tree ID:"), expected_tree);

    // 5. `commit -m` finalizes `@` and creates a fresh empty child `@`.
    let commit_out = assert_ok(
        &env.run_jj(&["commit", "-m", "c1: seed repository"]),
        "jj commit -m",
    );
    assert!(
        commit_out.contains("Parent commit (@-)") || commit_out.contains("c1: seed repository")
    );
    let show_c1 = assert_ok(&env.run_jj(&["show", "@-"]), "jj show @-");
    let c1_commit_id = parse_show_field(&show_c1, "Commit ID:");
    assert!(show_c1.contains("c1: seed repository"));

    // 6. `bookmark set` (and backwards-move protection + `-B`).
    let bm_out = assert_ok(
        &env.run_jj(&["bookmark", "set", "main", "-r", "@-"]),
        "jj bookmark set main -r @-",
    );
    assert!(bm_out.contains("bookmark main"));

    // 7. `log` and `op log`.
    let log_out = assert_ok(
        &env.run_jj(&["log", "--no-graph", "-n", "10"]),
        "jj log --no-graph -n 10",
    );
    assert!(log_out.contains("main"));
    assert!(log_out.contains("c1: seed repository"));

    let op_log_out = assert_ok(
        &env.run_jj(&["op", "log", "--no-graph", "-n", "10"]),
        "jj op log",
    );
    assert!(op_log_out.contains("add workspace") || op_log_out.contains("point bookmark main"));

    // 8. `new` + branching + `rebase`:
    // Create branch A on `main` adding `a.txt`.
    assert_ok(
        &env.run_jj(&["new", "main", "-m", "branch A"]),
        "jj new main (A)",
    );
    env.write_file_and_stream("a.txt", b"feature A\n").await;
    assert_ok(&env.run_jj(&["commit", "-m", "feat: A"]), "commit A");
    let show_a = assert_ok(&env.run_jj(&["show", "-r", "@-"]), "jj show -r @- (A)");
    let commit_a = parse_show_field(&show_a, "Commit ID:");

    // Switch to a new commit on `main` for branch B -> `a.txt` MUST be removed from `/workspace`!
    assert_ok(
        &env.run_jj(&["new", "main", "-m", "branch B"]),
        "jj new main (B)",
    );
    assert!(
        !env.ws_dir.join("a.txt").exists(),
        "switching @ back to main via `jj new main` must delete a.txt locally"
    );
    env.write_file_and_stream("b.txt", b"feature B\n").await;
    assert_ok(&env.run_jj(&["commit", "-m", "feat: B"]), "commit B");
    let show_b = assert_ok(&env.run_jj(&["show", "@-"]), "jj show @- (B)");
    let commit_b = parse_show_field(&show_b, "Commit ID:");
    let change_b = parse_show_field(&show_b, "Change ID:");

    // Advance `main` to `commit_a`, verify backwards move fails without `-B` and succeeds with
    // `-B`.
    assert_ok(
        &env.run_jj(&["bookmark", "set", "main", "-r", &commit_a]),
        "advance main to commit_a",
    );
    let backwards_fail = env.run_jj(&["bookmark", "set", "main", "-r", &c1_commit_id]);
    assert_eq!(backwards_fail.status.code(), Some(1));
    assert!(stderr_str(&backwards_fail).contains("backwards"));
    assert_ok(
        &env.run_jj(&["bookmark", "set", "main", "-r", &c1_commit_id, "-B"]),
        "move main backwards with -B",
    );
    assert_ok(
        &env.run_jj(&["bookmark", "set", "main", "--to", &commit_a]),
        "restore main to commit_a",
    );

    // Rebase `commit_b` onto `main` (`commit_a`).
    let rebase_out = assert_ok(
        &env.run_jj(&["rebase", "-r", &commit_b, "-d", "main"]),
        "jj rebase -r B -d main",
    );
    assert!(rebase_out.contains("Rebased"));

    // 9. `edit`: check out rebased `change_b` -> BOTH `a.txt` and `b.txt` must materialize on disk!
    assert_ok(&env.run_jj(&["edit", &change_b]), "jj edit rebased B");
    assert_eq!(
        fs::read_to_string(env.ws_dir.join("a.txt")).unwrap(),
        "feature A\n"
    );
    assert_eq!(
        fs::read_to_string(env.ws_dir.join("b.txt")).unwrap(),
        "feature B\n"
    );
    // `edit` back to `c1_commit_id` -> both `a.txt` and `b.txt` must be deleted from `/workspace`!
    assert_ok(&env.run_jj(&["edit", "-r", &c1_commit_id]), "jj edit -r c1");
    assert!(!env.ws_dir.join("a.txt").exists());
    assert!(!env.ws_dir.join("b.txt").exists());
    assert_eq!(
        WorkspaceMeta::load(&env.ws_dir).unwrap().tree_id,
        hash_workspace_git_tree_sha1(&env.ws_dir, true).unwrap()
    );

    // 10. `restore`: create a working copy on `main`, corrupt `README.md` & add `scratch.txt`, then
    //     `jj restore` from `@-` -> local files must revert on `/workspace`!
    assert_ok(&env.run_jj(&["new", "main"]), "jj new main before restore");
    assert!(env.ws_dir.join("a.txt").exists());
    env.write_file_and_stream("README.md", b"corrupted\n").await;
    env.write_file_and_stream("scratch.txt", b"temp\n").await;
    assert_ok(
        &env.run_jj(&["restore", "--from", "@-", "README.md", "scratch.txt"]),
        "jj restore README.md scratch.txt",
    );
    assert_eq!(
        fs::read_to_string(env.ws_dir.join("README.md")).unwrap(),
        "# JJ Server\n"
    );
    assert!(!env.ws_dir.join("scratch.txt").exists());

    // 11. `squash`: create parent commit + child commit with `squashed.txt`, squash `@` into `@-`.
    assert_ok(
        &env.run_jj(&["describe", "-m", "squash target base"]),
        "describe squash target",
    );
    env.write_file_and_stream("base_part.txt", b"part 1\n")
        .await;
    assert_ok(&env.run_jj(&["new", "@"]), "jj new @ for squash child");
    env.write_file_and_stream("squashed.txt", b"part 2\n").await;
    let squash_out = assert_ok(
        &env.run_jj(&["squash", "-m", "squashed parts 1 and 2"]),
        "jj squash -m",
    );
    assert!(squash_out.contains("Squashed"));
    let show_squashed = assert_ok(&env.run_jj(&["show", "@-"]), "show squashed @-");
    assert!(show_squashed.contains("squashed parts 1 and 2"));
    assert!(show_squashed.contains("base_part.txt"));
    assert!(show_squashed.contains("squashed.txt"));
    assert!(env.ws_dir.join("squashed.txt").exists());

    // 12. `abandon`: write `throwaway.txt` in `@`, then run `jj abandon` -> `throwaway.txt` must be
    //     deleted from `/workspace` on disk!
    env.write_file_and_stream("throwaway.txt", b"discard me\n")
        .await;
    assert!(env.ws_dir.join("throwaway.txt").exists());
    let abandon_out = assert_ok(&env.run_jj(&["abandon"]), "jj abandon");
    assert!(abandon_out.contains("Abandoned"));
    assert!(
        !env.ws_dir.join("throwaway.txt").exists(),
        "`jj abandon` must remove abandoned working-copy file from /workspace"
    );
    assert_eq!(
        WorkspaceMeta::load(&env.ws_dir).unwrap().tree_id,
        hash_workspace_git_tree_sha1(&env.ws_dir, true).unwrap()
    );
}

#[tokio::test]
async fn cli_rejections_missing_m_interactive_flags_and_unsupported_commands() {
    let tmp = Builder::new()
        .prefix("jjs-reject-")
        .tempdir_in(isolated_temp_root())
        .expect("create isolated temp dir");
    let run_jj = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_jj-lite"))
            .args(args)
            .current_dir(tmp.path())
            .env("JJ_SERVER_ACTOR_TOKEN", "placeholder")
            .env_remove("JJ_SERVER_URL")
            .env_remove("JJ_SERVER_WORKSPACE_ID")
            .env_remove("JJ_SERVER_SYNC_SOCK")
            .env_remove("JJ_SERVER_VFS_SOCKET")
            .env_remove("JJ_SERVER_TOKEN")
            .env_remove("JJ_SERVER_COMMIT_TOKEN")
            .output()
            .expect("spawn compiled jj binary")
    };

    // 1. Missing `-m` on `describe` & `commit` -> exit code 2.
    for args in [&["describe"][..], &["describe", "@"][..], &["commit"][..]] {
        let out = run_jj(args);
        assert_eq!(
            out.status.code(),
            Some(2),
            "expected exit code 2 for {args:?}, got {:?} (stderr: {})",
            out.status.code(),
            stderr_str(&out)
        );
        assert!(stderr_str(&out).contains("-m"));
    }

    // 2. Interactive / editor / tool flags rejected with exit code 2.
    for args in [
        &["commit", "-i"][..],
        &["squash", "--interactive"][..],
        &["-i", "status"][..],
        &["describe", "--editor"][..],
        &["diff", "--tool", "meld"][..],
    ] {
        let out = run_jj(args);
        assert_eq!(
            out.status.code(),
            Some(2),
            "expected exit code 2 for {args:?}, got {:?}",
            out.status.code()
        );
        let err = stderr_str(&out);
        assert!(
            err.contains("no pagers, editors, or interactive prompts"),
            "expected interactive rejection message, got: {err}"
        );
    }

    // 3. Unsupported commands (top-level, `op <other>`, `bookmark <other>`) -> exit code 2 and
    //    exact supported command list on stderr.
    for args in [
        &["git", "push"][..],
        &["split"][..],
        &["op", "undo"][..],
        &["bookmark", "list"][..],
        &["op"][..],
        &["bookmark"][..],
    ] {
        let out = run_jj(args);
        assert_eq!(
            out.status.code(),
            Some(2),
            "expected exit code 2 for {args:?}, got {:?}",
            out.status.code()
        );
        let err = stderr_str(&out);
        for cmd in SUPPORTED_COMMANDS {
            assert!(
                err.contains(cmd),
                "stderr for {args:?} missing supported command `{cmd}`:\n{err}"
            );
        }
    }
}

struct RecordingServerHandler {
    seen: Mutex<Vec<(Vec<String>, PathBuf)>>,
}

impl ServerSubcommands for RecordingServerHandler {
    fn execute<'a>(
        &'a self,
        args: &'a [String],
        cwd: &'a Path,
    ) -> Pin<Box<dyn Future<Output = anyhow::Result<i32>> + Send + 'a>> {
        self.seen
            .lock()
            .unwrap()
            .push((args.to_vec(), cwd.to_path_buf()));
        Box::pin(async { Ok(0) })
    }
}

#[tokio::test]
async fn server_subcommands_delegation_passes_repository_as_effective_cwd() {
    let handler = RecordingServerHandler {
        seen: Mutex::new(Vec::new()),
    };
    let args: Vec<String> = vec![
        "-R".into(),
        "/tmp/custom-ws".into(),
        "--no-pager".into(),
        "server".into(),
        "test".into(),
        "@-".into(),
        "//shop/...".into(),
    ];
    let code = jj_lite::commands::run_cli_with_server(&args, Path::new("/tmp/orig"), &handler)
        .await
        .unwrap();
    assert_eq!(code, 0);
    let recorded = handler.seen.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(
        recorded[0].0,
        vec![
            "test".to_string(),
            "@-".to_string(),
            "//shop/...".to_string()
        ]
    );
    assert_eq!(recorded[0].1, PathBuf::from("/tmp/custom-ws"));
}

#[tokio::test]
async fn jj_fails_closed_without_actor_token_or_ate_bundle() {
    let tmp = Builder::new()
        .prefix("jjs-notok-")
        .tempdir_in(isolated_temp_root())
        .expect("create isolated temp dir");
    let ws_dir = tmp.path().join("workspace");
    fs::create_dir_all(&ws_dir).expect("create workspace dir");
    let sock_path = tmp.path().join("sync.sock");
    WorkspaceMeta {
        server_url: "http://127.0.0.1:9".into(),
        project_id: "test-proj".into(),
        repo_id: "test-repo".into(),
        workspace_id: "test-repo/default".into(),
        workspace_dir: ws_dir.to_string_lossy().into_owned(),
        sync_sock: sock_path.to_string_lossy().into_owned(),
        mount_control_socket: None,
        wc_commit_id: "0".repeat(40),
        wc_change_id: "z".repeat(32),
        operation_id: "op-0".into(),
        tree_id: EMPTY_TREE_SHA1_HEX.into(),
    }
    .save(&ws_dir)
    .expect("save WorkspaceMeta");

    let out = Command::new(env!("CARGO_BIN_EXE_jj-lite"))
        .args(["status"])
        .current_dir(&ws_dir)
        .env_remove("JJ_SERVER_ACTOR_TOKEN")
        .env_remove("JJ_SERVER_TOKEN")
        .env_remove("JJ_SERVER_COMMIT_TOKEN")
        .env_remove("ATE_TRUST_BUNDLE")
        .env_remove("JJ_SERVER_URL")
        .env_remove("JJ_SERVER_WORKSPACE_ID")
        .env_remove("JJ_SERVER_SYNC_SOCK")
        .env_remove("JJ_SERVER_VFS_SOCKET")
        .output()
        .expect("spawn jj without token");
    assert!(
        !out.status.success(),
        "jj status without JJ_SERVER_ACTOR_TOKEN must fail closed"
    );
    let err = stderr_str(&out);
    assert!(
        err.contains("JJ_SERVER_ACTOR_TOKEN"),
        "expected JJ_SERVER_ACTOR_TOKEN diagnostic, got: {err}"
    );
}

#[derive(Clone, Default)]
struct VfsRecordingWorkspacesServer {
    seen_commit_tokens: Arc<Mutex<Vec<Option<String>>>>,
    seen_auth_headers: Arc<Mutex<Vec<Option<String>>>>,
    action_min_seqs: Arc<Mutex<Vec<i64>>>,
    next_tree_hex: Arc<Mutex<String>>,
    next_conflicted_paths: Arc<Mutex<Vec<String>>>,
    next_working_copy_changes: Arc<Mutex<Vec<ChangeEntry>>>,
}

#[tonic::async_trait]
impl Workspaces for VfsRecordingWorkspacesServer {
    async fn open_workspace(
        &self,
        req: Request<OpenWorkspaceRequest>,
    ) -> Result<Response<OpenWorkspaceResponse>, Status> {
        let inner = req.into_inner();
        Ok(Response::new(OpenWorkspaceResponse {
            workspace_id: format!("{}/{}", inner.repo_id, inner.name),
            wc_commit_id: "1".repeat(40),
            wc_change_id: "k".repeat(32),
            operation_id: "a".repeat(32),
            tree_id: "a".repeat(40),
        }))
    }

    async fn write_changes(
        &self,
        _req: Request<WriteChangesRequest>,
    ) -> Result<Response<WriteChangesResponse>, Status> {
        Ok(Response::new(WriteChangesResponse::default()))
    }

    async fn run_actions(
        &self,
        req: Request<RunActionsRequest>,
    ) -> Result<Response<RunActionsResponse>, Status> {
        self.seen_commit_tokens.lock().unwrap().push(
            req.metadata()
                .get("x-jj-server-commit-token")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned),
        );
        self.seen_auth_headers.lock().unwrap().push(
            req.metadata()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned),
        );
        let inner = req.into_inner();
        self.action_min_seqs.lock().unwrap().push(inner.min_seq);
        let tree_hex = self.next_tree_hex.lock().unwrap().clone();
        let conflicted_paths = self.next_conflicted_paths.lock().unwrap().clone();
        let working_copy_changes = self.next_working_copy_changes.lock().unwrap().clone();
        let mut resp = Response::new(RunActionsResponse {
            wc_commit_id: "3".repeat(40),
            wc_change_id: "n".repeat(32),
            operation_id: "c".repeat(32),
            output: "Swapped working copy".into(),
            conflicted_paths,
            working_copy_changes,
            created_commit_id: String::new(),
            touched_commit_ids: vec!["3".repeat(40)],
        });
        resp.metadata_mut().insert(
            "x-wc-tree-id",
            tonic::metadata::MetadataValue::try_from(tree_hex.as_str()).unwrap(),
        );
        Ok(resp)
    }

    async fn query(&self, req: Request<QueryRequest>) -> Result<Response<QueryResponse>, Status> {
        self.seen_commit_tokens.lock().unwrap().push(
            req.metadata()
                .get("x-jj-server-commit-token")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned),
        );
        self.seen_auth_headers.lock().unwrap().push(
            req.metadata()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned),
        );
        Ok(Response::new(QueryResponse {
            output: "The working copy has no changes.\n".into(),
            exit_code: 0,
            wc_commit_id: "1".repeat(40),
            operation_id: "a".repeat(32),
            resolved_commit_ids: vec!["1".repeat(40)],
            truncated: false,
        }))
    }

    async fn checkout(
        &self,
        _req: Request<CheckoutRequest>,
    ) -> Result<Response<CheckoutResponse>, Status> {
        Err(Status::failed_precondition(
            "Checkout must not be invoked during jj server init --mount",
        ))
    }

    async fn close_workspace(
        &self,
        _req: Request<CloseWorkspaceRequest>,
    ) -> Result<Response<CloseWorkspaceResponse>, Status> {
        Ok(Response::new(CloseWorkspaceResponse { closed: true }))
    }

    async fn read_tree(
        &self,
        _req: Request<ReadTreeRequest>,
    ) -> Result<Response<ReadTreeResponse>, Status> {
        Err(Status::unimplemented("read_tree not mocked"))
    }

    type ReadBlobStream = std::pin::Pin<
        Box<
            dyn tonic::codegen::tokio_stream::Stream<Item = Result<ReadBlobResponse, Status>>
                + Send
                + 'static,
        >,
    >;

    async fn read_blob(
        &self,
        _req: Request<ReadBlobRequest>,
    ) -> Result<Response<Self::ReadBlobStream>, Status> {
        Err(Status::unimplemented("read_blob not mocked"))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vfs_mount_lifecycle_init_flush_swap_base_unmount_and_commit_token_headers() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = Builder::new()
        .prefix("jjs-vfs-int-")
        .tempdir_in(isolated_temp_root())
        .unwrap();
    let ws_dir = tmp.path().join("workspace");
    let vfs_state = tmp.path().join("vfs-state");
    let vfs_sock = vfs_state.join("vfs.sock");
    let vfs_args_log = tmp.path().join("vfs-args.json");

    let srv = VfsRecordingWorkspacesServer {
        next_tree_hex: Arc::new(Mutex::new("b".repeat(40))),
        ..Default::default()
    };
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = tcp.local_addr().unwrap();
    let incoming = TcpIncoming::from_listener(tcp, true, None).unwrap();
    let srv_clone = srv.clone();
    let grpc_task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(WorkspacesServer::new(srv_clone))
            .serve_with_incoming(incoming)
            .await;
    });

    // Mock `jj-vfs` script that writes `--ready-file` and stays alive briefly so `jj server init
    // --mount` succeeds.
    let mock_vfs = tmp.path().join("mock-jj-vfs.py");
    fs::write(
        &mock_vfs,
        r#"#!/usr/bin/env python3
import json, os, sys, time
args = sys.argv[1:]
with open(os.environ["MOCK_VFS_ARGS_LOG"], "w", encoding="utf-8") as fh:
    json.dump(args, fh)
ready_file = None
ctrl_sock = None
for i, a in enumerate(args):
    if a == "--ready-file" and i + 1 < len(args):
        ready_file = args[i + 1]
    elif a == "--control-socket" and i + 1 < len(args):
        ctrl_sock = args[i + 1]
if ready_file:
    os.makedirs(os.path.dirname(ready_file), exist_ok=True)
    with open(ready_file, "w", encoding="utf-8") as fh:
        json.dump({"pid": os.getpid(), "control_socket": ctrl_sock or ""}, fh)
time.sleep(0.2)
"#,
    )
    .unwrap();
    fs::set_permissions(&mock_vfs, fs::Permissions::from_mode(0o755)).unwrap();

    // 1. `jj server init --mount` opens workspace (zero Checkout!), stores mount_control_socket, and
    //    passes flags to jj-vfs.
    let init_out = Command::new(env!("CARGO_BIN_EXE_jj-lite"))
        .args([
            "server",
            "init",
            "--mount",
            "--server",
            &format!("http://{grpc_addr}"),
            "--project",
            "proj-vfs",
            "--repo",
            "repo-vfs",
            "--cache-socket",
            "/run/jj-cache/jj-cache.sock",
            "--cache-size-bytes",
            "33554432",
            "--ignore-patterns",
            "dist/,*.log",
            "--vfs-sock",
            vfs_sock.to_str().unwrap(),
            ws_dir.to_str().unwrap(),
        ])
        .env("JJ_SERVER_TOKEN", "bearer-via-jj-server-token")
        .env("JJ_SERVER_VFS_STATE_DIR", &vfs_state)
        .env("JJ_VFS_BIN", &mock_vfs)
        .env("MOCK_VFS_ARGS_LOG", &vfs_args_log)
        .env_remove("JJ_SERVER_ACTOR_TOKEN")
        .env_remove("JJ_SERVER_COMMIT_TOKEN")
        .env_remove("JJ_SERVER_VFS_SOCKET")
        .output()
        .unwrap();
    assert_ok(&init_out, "jj server init --mount");

    let recorded_args: Vec<String> =
        serde_json::from_str(&fs::read_to_string(&vfs_args_log).unwrap()).unwrap();
    assert_eq!(recorded_args[0], "mount");
    assert!(recorded_args.contains(&"--ready-file".to_string()));
    assert!(recorded_args.contains(&"--cache-socket".to_string()));
    assert!(recorded_args.contains(&"--cache-size-bytes".to_string()));
    assert!(recorded_args.contains(&"--ignore-patterns".to_string()));

    let meta = WorkspaceMeta::load(&ws_dir).unwrap();
    assert_eq!(
        meta.mount_control_socket.as_deref(),
        Some(vfs_sock.to_str().unwrap())
    );

    // 2. Bind mock VFS control socket to record `flush`, `swap_base`, and `unmount` requests.
    let seen_vfs_ops: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = seen_vfs_ops.clone();
    let vfs_listener = UnixListener::bind(&vfs_sock).unwrap();
    let vfs_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = vfs_listener.accept().await else {
                break;
            };
            let (rd, mut wr) = stream.into_split();
            let mut reader = BufReader::new(rd);
            let mut line = String::new();
            if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                continue;
            }
            let req: VfsControlRequest = serde_json::from_str(line.trim()).unwrap();
            let resp = match req {
                VfsControlRequest::Flush { .. } => {
                    seen_clone.lock().unwrap().push("flush".into());
                    VfsControlResponse {
                        ok: true,
                        applied_seq: 42,
                        pending_paths: 0,
                        base_tree_id: None,
                        base_commit_id: None,
                        base_generation: None,
                        error: None,
                    }
                }
                VfsControlRequest::SwapBase {
                    tree_id, commit_id, ..
                } => {
                    seen_clone.lock().unwrap().push(format!(
                        "swap_base:{tree_id}:{}",
                        commit_id.as_deref().unwrap_or("")
                    ));
                    VfsControlResponse {
                        ok: true,
                        applied_seq: 42,
                        pending_paths: 0,
                        base_tree_id: Some(tree_id),
                        base_commit_id: commit_id,
                        base_generation: Some(2),
                        error: None,
                    }
                }
                VfsControlRequest::Unmount { flush, .. } => {
                    seen_clone
                        .lock()
                        .unwrap()
                        .push(format!("unmount:{}", flush.unwrap_or(true)));
                    VfsControlResponse {
                        ok: true,
                        applied_seq: 42,
                        pending_paths: 0,
                        base_tree_id: None,
                        base_commit_id: None,
                        base_generation: None,
                        error: None,
                    }
                }
                _ => VfsControlResponse {
                    ok: true,
                    applied_seq: 42,
                    pending_paths: 0,
                    base_tree_id: None,
                    base_commit_id: None,
                    base_generation: None,
                    error: None,
                },
            };
            let mut out = serde_json::to_vec(&resp).unwrap();
            out.push(b'\n');
            let _ = wr.write_all(&out).await;
        }
    });

    // 3. `jj new`, `jj edit`, and `jj rebase` must call `flush` BEFORE RunActions and `swap_base`
    //    AFTER, and forward `JJ_SERVER_COMMIT_TOKEN` + `JJ_SERVER_TOKEN` headers cleanly!
    for args in [
        &["new", "@"][..],
        &["edit", "@"][..],
        &["rebase", "-r", "@", "-d", "@-"][..],
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_jj-lite"))
            .args(args)
            .current_dir(&ws_dir)
            .env("JJ_SERVER_COMMIT_TOKEN", "jjscs1.test.sig")
            .env("JJ_SERVER_TOKEN", "tok-from-env")
            .env_remove("JJ_SERVER_ACTOR_TOKEN")
            .env_remove("JJ_SERVER_VFS_SOCKET")
            .output()
            .unwrap();
        assert_ok(&out, &format!("jj {args:?} on VFS mount"));
    }

    // 4. `jj server unmount` sends `unmount` over `mount_control_socket`.
    let unmount_out = Command::new(env!("CARGO_BIN_EXE_jj-lite"))
        .args(["server", "unmount"])
        .current_dir(&ws_dir)
        .env_remove("JJ_SERVER_VFS_SOCKET")
        .output()
        .unwrap();
    assert_ok(&unmount_out, "jj server unmount");

    let ops = seen_vfs_ops.lock().unwrap().clone();
    let expected_swap = format!("swap_base:{}:{}", "b".repeat(40), "3".repeat(40));
    assert_eq!(
        ops,
        vec![
            "flush".to_string(),
            expected_swap.clone(),
            "flush".to_string(),
            expected_swap.clone(),
            "flush".to_string(),
            expected_swap,
            "unmount:true".to_string(),
        ]
    );
    assert_eq!(
        srv.action_min_seqs.lock().unwrap().as_slice(),
        &[42, 42, 42]
    );
    assert!(srv
        .seen_commit_tokens
        .lock()
        .unwrap()
        .iter()
        .all(|t| t.as_deref() == Some("jjscs1.test.sig")));
    assert!(srv
        .seen_auth_headers
        .lock()
        .unwrap()
        .iter()
        .all(|h| h.as_deref() == Some("Bearer tok-from-env")));

    vfs_task.abort();
    grpc_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vfs_conflicted_merge_sends_conflict_overlays_without_dirtying_mount_and_clears_on_resolve()
{
    let tmp = Builder::new()
        .prefix("jjs-vfs-conf-")
        .tempdir_in(isolated_temp_root())
        .unwrap();
    let ws_dir = tmp.path().join("workspace");
    fs::create_dir_all(&ws_dir).unwrap();
    let vfs_state = tmp.path().join("vfs-state");
    fs::create_dir_all(&vfs_state).unwrap();
    let vfs_sock = vfs_state.join("vfs.sock");
    let sync_sock = tmp.path().join("sync.sock");

    let conflict_markers = b"<<<<<<< Conflict 1 of 1\n%%%%%%% Changes from base\n-base\n+side1\n+++++++ side2\nside2\n>>>>>>> Conflict 1 of 1 ends\n";
    let clean_base_tree = "d".repeat(40);
    let resolved_tree = "e".repeat(40);

    let srv = VfsRecordingWorkspacesServer {
        next_tree_hex: Arc::new(Mutex::new(clean_base_tree.clone())),
        next_conflicted_paths: Arc::new(Mutex::new(vec!["conflict.txt".into()])),
        next_working_copy_changes: Arc::new(Mutex::new(vec![
            ChangeEntry {
                path: "non_conflicted_sibling.txt".into(),
                kind: ChangeKind::File as i32,
                content: b"lazy from base\n".to_vec(),
                symlink_target: String::new(),
                executable: false,
                seq: 0,
            },
            ChangeEntry {
                path: "conflict.txt".into(),
                kind: ChangeKind::File as i32,
                content: conflict_markers.to_vec(),
                symlink_target: String::new(),
                executable: false,
                seq: 0,
            },
        ])),
        ..Default::default()
    };

    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = tcp.local_addr().unwrap();
    let incoming = TcpIncoming::from_listener(tcp, true, None).unwrap();
    let srv_clone = srv.clone();
    let grpc_task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(WorkspacesServer::new(srv_clone))
            .serve_with_incoming(incoming)
            .await;
    });

    WorkspaceMeta {
        server_url: format!("http://{grpc_addr}"),
        project_id: "proj-conf".into(),
        repo_id: "repo-conf".into(),
        workspace_id: "repo-conf/default".into(),
        workspace_dir: ws_dir.to_string_lossy().into_owned(),
        sync_sock: sync_sock.to_string_lossy().into_owned(),
        mount_control_socket: Some(vfs_sock.to_string_lossy().into_owned()),
        wc_commit_id: "1".repeat(40),
        wc_change_id: "k".repeat(32),
        operation_id: "a".repeat(32),
        tree_id: "a".repeat(40),
    }
    .save(&ws_dir)
    .unwrap();

    #[derive(Clone)]
    struct RecordedSwap {
        tree_id: String,
        conflict_overlays: Vec<WireChangeEntry>,
    }

    let recorded_swaps: Arc<Mutex<Vec<RecordedSwap>>> = Arc::new(Mutex::new(Vec::new()));
    let swaps_clone = recorded_swaps.clone();
    let vfs_listener = UnixListener::bind(&vfs_sock).unwrap();
    let vfs_task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = vfs_listener.accept().await else {
                break;
            };
            let (rd, mut wr) = stream.into_split();
            let mut reader = BufReader::new(rd);
            let mut line = String::new();
            if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                continue;
            }
            let req: VfsControlRequest = serde_json::from_str(line.trim()).unwrap();
            let resp = match req {
                VfsControlRequest::SwapBase {
                    tree_id,
                    commit_id,
                    conflict_overlays,
                } => {
                    swaps_clone.lock().unwrap().push(RecordedSwap {
                        tree_id: tree_id.clone(),
                        conflict_overlays,
                    });
                    VfsControlResponse {
                        ok: true,
                        applied_seq: 7,
                        pending_paths: 0,
                        base_tree_id: Some(tree_id),
                        base_commit_id: commit_id,
                        base_generation: Some(2),
                        error: None,
                    }
                }
                _ => VfsControlResponse {
                    ok: true,
                    applied_seq: 7,
                    pending_paths: 0,
                    base_tree_id: None,
                    base_commit_id: None,
                    base_generation: None,
                    error: None,
                },
            };
            let mut out = serde_json::to_vec(&resp).unwrap();
            out.push(b'\n');
            let _ = wr.write_all(&out).await;
        }
    });

    // 1. Conflicted merge under jj-vfs must send clean base tree + ONLY conflicted overlay entry,
    //    and MUST NOT write files directly onto ws_dir (zero mountpoint dirtying).
    let merge_out = Command::new(env!("CARGO_BIN_EXE_jj-lite"))
        .args(["new", "side1", "side2"])
        .current_dir(&ws_dir)
        .env("JJ_SERVER_ACTOR_TOKEN", "test-tok")
        .env_remove("JJ_SERVER_URL")
        .env_remove("JJ_SERVER_WORKSPACE_ID")
        .env_remove("JJ_SERVER_SYNC_SOCK")
        .env_remove("JJ_SERVER_VFS_SOCKET")
        .output()
        .unwrap();
    assert_ok(&merge_out, "jj new side1 side2 conflicted under VFS");
    assert!(
        stderr_str(&merge_out).contains("New conflicts appeared in 1 path(s):"),
        "expected conflict banner on stderr, got: {}",
        stderr_str(&merge_out)
    );
    assert!(
        !ws_dir.join("conflict.txt").exists(),
        "jj-lite must NOT write conflicted files directly onto VFS mountpoint"
    );
    assert!(
        !ws_dir.join("non_conflicted_sibling.txt").exists(),
        "jj-lite must NOT materialize non-conflicted siblings onto VFS mountpoint"
    );

    // 2. Subsequent resolved commit must send clean base tree with EMPTY conflict_overlays so
    //    jj-vfs clears the read-only conflict overlay layer.
    *srv.next_tree_hex.lock().unwrap() = resolved_tree.clone();
    srv.next_conflicted_paths.lock().unwrap().clear();
    srv.next_working_copy_changes.lock().unwrap().clear();

    let commit_out = Command::new(env!("CARGO_BIN_EXE_jj-lite"))
        .args(["commit", "-m", "resolved conflict"])
        .current_dir(&ws_dir)
        .env("JJ_SERVER_ACTOR_TOKEN", "test-tok")
        .env_remove("JJ_SERVER_URL")
        .env_remove("JJ_SERVER_WORKSPACE_ID")
        .env_remove("JJ_SERVER_SYNC_SOCK")
        .env_remove("JJ_SERVER_VFS_SOCKET")
        .output()
        .unwrap();
    assert_ok(&commit_out, "jj commit resolved under VFS");

    let swaps = recorded_swaps.lock().unwrap().clone();
    assert_eq!(swaps.len(), 2);
    assert_eq!(swaps[0].tree_id, clean_base_tree);
    assert_eq!(
        swaps[0].conflict_overlays.len(),
        1,
        "only conflicted path should be sent as conflict overlay"
    );
    let decoded = ChangeEntry::try_from(swaps[0].conflict_overlays[0].clone()).unwrap();
    assert_eq!(decoded.path, "conflict.txt");
    assert_eq!(decoded.content, conflict_markers);

    assert_eq!(swaps[1].tree_id, resolved_tree);
    assert!(
        swaps[1].conflict_overlays.is_empty(),
        "resolved commit must clear conflict_overlays"
    );

    vfs_task.abort();
    grpc_task.abort();
}
