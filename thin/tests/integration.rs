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

//! End-to-end integration tests for `jj-server-thin` against ephemeral `jj-server` instances.

use std::fs;
use std::path::Path;

use assert_cmd::Command;
use serde_json::Value;

fn thin_cmd() -> Command {
    let mut cmd = Command::cargo_bin("jj-server-thin").expect("jj-server-thin binary should build");
    for var in [
        "JJ_SERVER_URL",
        "JJ_SERVER_PROJECT",
        "JJ_SERVER_REPO",
        "JJ_SERVER_BASE",
        "JJ_SERVER_CLIENT_AUTH_TOKEN",
        "JJ_SERVER_CLIENT_AUTH_TOKEN_FILE",
        "JJ_SERVER_COMMIT_TOKEN",
        "JJ_SERVER_MAX_MESSAGE_BYTES",
    ] {
        cmd.env_remove(var);
    }
    cmd
}

fn run_json(cmd: &mut Command) -> Value {
    let output = cmd.output().expect("command should execute");
    assert!(
        output.status.success(),
        "command failed (exit {:?}):\nstdout: {}\nstderr: {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("stdout should be valid JSON")
}

#[tokio::test]
async fn end_to_end_open_track_commit_query_checkout_rebase_merge_close() {
    let server = testutils::spawn_server().await;
    let ws1 = tempfile::tempdir().unwrap();
    let ws2 = tempfile::tempdir().unwrap();

    // 1. Open workspace 1.
    let open1 = run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "thin-proj"])
            .args(["--repo", "thin-repo-1"])
            .arg(ws1.path()),
    );
    assert_eq!(open1["workspace_id"], "thin-repo-1/default");
    assert!(ws1.path().join(".jj-server-thin/state.json").is_file());
    assert!(!ws1.path().join(".jj").exists());

    // 2. Write files, check status and diff --name-only, then commit.
    fs::create_dir_all(ws1.path().join("src")).unwrap();
    fs::write(ws1.path().join("README.md"), b"hello thin\n").unwrap();
    fs::write(
        ws1.path().join("src/lib.rs"),
        b"pub fn one() -> u32 { 1 }\n",
    )
    .unwrap();

    let diff_out = thin_cmd()
        .current_dir(ws1.path())
        .args(["diff", "--name-only"])
        .output()
        .unwrap();
    assert!(diff_out.status.success());
    let diff_str = String::from_utf8_lossy(&diff_out.stdout);
    assert!(diff_str.contains("README.md"), "diff was: {diff_str}");
    assert!(diff_str.contains("src/lib.rs"), "diff was: {diff_str}");

    let status_out = thin_cmd()
        .current_dir(ws1.path())
        .arg("status")
        .output()
        .unwrap();
    assert!(status_out.status.success());
    let status_str = String::from_utf8_lossy(&status_out.stdout);
    assert!(status_str.contains("README.md"), "status was: {status_str}");

    let c1_json = run_json(thin_cmd().current_dir(ws1.path()).args([
        "--json",
        "commit",
        "-m",
        "initial files",
    ]));
    let c1_id = c1_json["commit"].as_str().unwrap().to_string();
    assert_eq!(c1_id.len(), 40);

    // 3. Rapid same-size overwrite + delete in commit 2 (exercises racy-mtime check + delete).
    fs::write(ws1.path().join("README.md"), b"hello NEXT\n").unwrap();
    fs::remove_file(ws1.path().join("src/lib.rs")).unwrap();

    let c2_out = thin_cmd()
        .current_dir(ws1.path())
        .args(["commit", "-m", "update readme and drop lib"])
        .output()
        .unwrap();
    assert!(c2_out.status.success());
    let c2_stdout = String::from_utf8_lossy(&c2_out.stdout);
    // Plain-text commit output must include a 40-char hex commit ID for script parsing.
    assert!(
        c2_stdout.contains("Committed ")
            || c2_stdout
                .split_whitespace()
                .any(|w| w.len() == 40 && w.bytes().all(|b| b.is_ascii_hexdigit())),
        "plain commit output missing 40-char commit ID: {c2_stdout}"
    );

    // 4. Query log and revset.
    let log_out = thin_cmd()
        .current_dir(ws1.path())
        .args(["log", "-r", "@-", "--no-graph", "-T", "commit_id"])
        .output()
        .unwrap();
    assert!(log_out.status.success());
    let c2_id = String::from_utf8_lossy(&log_out.stdout).trim().to_string();
    assert_eq!(c2_id.len(), 40);
    assert_ne!(c2_id, c1_id);

    let revset_json = run_json(
        thin_cmd()
            .current_dir(ws1.path())
            .args(["--json", "query", "revset", "@-"]),
    );
    assert_eq!(revset_json["resolved_commit_ids"][0], c2_id);

    // 5. Describe `@-` and verify via query show.
    run_json(thin_cmd().current_dir(ws1.path()).args([
        "--json",
        "describe",
        "-r",
        "@-",
        "-m",
        "renamed second commit",
    ]));
    let show_out = thin_cmd()
        .current_dir(ws1.path())
        .args(["query", "show", "@-"])
        .output()
        .unwrap();
    assert!(show_out.status.success());
    assert!(String::from_utf8_lossy(&show_out.stdout).contains("renamed second commit"));

    // 6. Open a second workspace at c1_id and verify initial tree materialization.
    let open2 = run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "thin-proj"])
            .args(["--repo", "thin-repo-2"])
            .args(["--base", &c1_id])
            .arg(ws2.path()),
    );
    assert_eq!(open2["checked_out_changes"], 2);
    assert_eq!(
        fs::read_to_string(ws2.path().join("README.md")).unwrap(),
        "hello thin\n"
    );
    assert_eq!(
        fs::read_to_string(ws2.path().join("src/lib.rs")).unwrap(),
        "pub fn one() -> u32 { 1 }\n"
    );

    // Create a sibling branch in ws2, commit, rebase it onto c2_id, and verify the rebased tree.
    fs::write(ws2.path().join("branch.txt"), b"from ws2\n").unwrap();
    let c3_json = run_json(thin_cmd().current_dir(ws2.path()).args([
        "--json",
        "commit",
        "-m",
        "ws2 branch commit",
    ]));
    let c3_id = c3_json["commit"].as_str().unwrap().to_string();

    // Create a new empty commit on c1_id via `new`, then verify detached `checkout --read-only`
    // and return to `@` via `checkout` / `open`.
    let side_json = run_json(thin_cmd().current_dir(ws2.path()).args([
        "--json",
        "new",
        &c1_id,
        "-m",
        "side branch",
    ]));
    let side_branch_id = side_json["wc_commit_id"].as_str().unwrap().to_string();
    assert!(!ws2.path().join("branch.txt").exists());

    // Read-only checkout of c3_id materializes branch.txt without moving `@`.
    let co_json = run_json(thin_cmd().current_dir(ws2.path()).args([
        "--json",
        "checkout",
        "--read-only",
        &c3_id,
    ]));
    assert_eq!(co_json["commit_id"], c3_id);
    assert_eq!(co_json["read_only"], true);
    assert_eq!(
        fs::read_to_string(ws2.path().join("branch.txt")).unwrap(),
        "from ws2\n"
    );

    // Read-only queries while detached must succeed without snapshotting detached files onto `@`.
    let detached_diff = thin_cmd()
        .current_dir(ws2.path())
        .args(["diff", "-r", &side_branch_id, "--name-only"])
        .output()
        .unwrap();
    assert!(detached_diff.status.success());
    assert!(
        String::from_utf8_lossy(&detached_diff.stdout)
            .trim()
            .is_empty(),
        "detached query must not snapshot detached files onto @: {}",
        String::from_utf8_lossy(&detached_diff.stdout)
    );

    // Mutating commands must fail while detached in read-only mode.
    for mutating_args in [
        vec!["sync"],
        vec!["commit", "-m", "should fail"],
        vec!["new", "-m", "should fail"],
        vec!["describe", "-m", "should fail"],
        vec!["rebase", "-r", "@", "-d", &c1_id],
        vec!["merge", &c1_id, &c3_id, "-m", "should fail"],
        vec!["squash"],
        vec!["abandon"],
        vec!["restore"],
        vec!["bookmark", "set", "blocked"],
    ] {
        let out = thin_cmd()
            .current_dir(ws2.path())
            .args(&mutating_args)
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "mutating command {mutating_args:?} must fail while detached"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("detached read-only mode"),
            "unexpected detached error for {mutating_args:?}: {stderr}"
        );
    }

    // A second clean `checkout --read-only` switches detached commits cleanly.
    let co2_json = run_json(thin_cmd().current_dir(ws2.path()).args([
        "--json",
        "checkout",
        "--read-only",
        &c1_id,
    ]));
    assert_eq!(co2_json["commit_id"], c1_id);
    assert!(!ws2.path().join("branch.txt").exists());

    run_json(thin_cmd().current_dir(ws2.path()).args([
        "--json",
        "checkout",
        "--read-only",
        &c3_id,
    ]));
    assert_eq!(
        fs::read_to_string(ws2.path().join("branch.txt")).unwrap(),
        "from ws2\n"
    );

    // Local edits on top of a detached read-only tree block switching or reattaching.
    fs::write(ws2.path().join("branch.txt"), b"local detached edit\n").unwrap();
    for blocked_args in [
        vec!["checkout", "--read-only", &c1_id],
        vec!["checkout", &c1_id],
        vec!["edit", &c1_id],
    ] {
        let out = thin_cmd()
            .current_dir(ws2.path())
            .args(&blocked_args)
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "dirty detached workspace must block {blocked_args:?}"
        );
    }
    let dirty_open = thin_cmd()
        .arg("open")
        .args(["--server", server.url()])
        .args(["--project", "thin-proj"])
        .args(["--repo", "thin-repo-2"])
        .arg(ws2.path())
        .output()
        .unwrap();
    assert!(!dirty_open.status.success());

    // Revert the local edit, then verify `open --no-checkout` still refuses while detached and
    // normal `open` restores `@` cleanly.
    fs::write(ws2.path().join("branch.txt"), b"from ws2\n").unwrap();
    let detached_noc = thin_cmd()
        .arg("open")
        .arg("--no-checkout")
        .args(["--server", server.url()])
        .args(["--project", "thin-proj"])
        .args(["--repo", "thin-repo-2"])
        .arg(ws2.path())
        .output()
        .unwrap();
    assert!(!detached_noc.status.success());

    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "thin-proj"])
            .args(["--repo", "thin-repo-2"])
            .arg(ws2.path()),
    );
    assert!(!ws2.path().join("branch.txt").exists());

    // Detach to c3_id again and leave detached mode via default `checkout <c1_id>`.
    run_json(thin_cmd().current_dir(ws2.path()).args([
        "--json",
        "checkout",
        "--read-only",
        &c3_id,
    ]));
    assert!(ws2.path().join("branch.txt").exists());
    run_json(
        thin_cmd()
            .current_dir(ws2.path())
            .args(["--json", "checkout", &c1_id]),
    );
    assert!(!ws2.path().join("branch.txt").exists());

    // Verify the previously empty "side branch" commit stayed untouched and empty.
    let side_diff = thin_cmd()
        .current_dir(ws2.path())
        .args(["diff", "-r", &side_branch_id, "--name-only"])
        .output()
        .unwrap();
    assert!(side_diff.status.success());
    assert!(
        String::from_utf8_lossy(&side_diff.stdout).trim().is_empty(),
        "side branch commit must stay empty after detached checkout, got diff: {}",
        String::from_utf8_lossy(&side_diff.stdout)
    );

    // Create a fresh commit on c1_id and rebase `@` onto c3_id.
    run_json(thin_cmd().current_dir(ws2.path()).args([
        "--json",
        "new",
        &c1_id,
        "-m",
        "side branch 2",
    ]));
    let rebase_json = run_json(
        thin_cmd()
            .current_dir(ws2.path())
            .args(["--json", "rebase", "-r", "@", "-d", &c3_id]),
    );
    assert!(
        rebase_json["conflicted_paths"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    // Merge c2 (in ws1) and c3 (in ws2) into a multi-parent merge commit.
    let merge_json = run_json(thin_cmd().current_dir(ws2.path()).args([
        "--json",
        "merge",
        &c2_id,
        &c3_id,
        "-m",
        "merge ws1 and ws2",
        "--bookmark",
        "main",
    ]));
    assert_eq!(merge_json["commit"].as_str().unwrap().len(), 40);
    assert!(
        merge_json["conflicted_paths"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        fs::read_to_string(ws2.path().join("README.md")).unwrap(),
        "hello NEXT\n"
    );
    assert_eq!(
        fs::read_to_string(ws2.path().join("branch.txt")).unwrap(),
        "from ws2\n"
    );

    // 8. Close workspace 1 and verify local state is removed.
    let close_json = run_json(thin_cmd().current_dir(ws1.path()).args(["--json", "close"]));
    assert_eq!(close_json["closed"], true);
    assert!(!ws1.path().join(".jj-server-thin/state.json").exists());
}

#[tokio::test]
async fn bearer_token_file_auth_works_and_never_persists_token() {
    let secret = "super-secret-thin-bearer-token-12345";
    let server = testutils::spawn_server_with_env(&[("JJ_SERVER_AUTH_TOKEN", secret)], &[]).await;
    let ws = tempfile::tempdir().unwrap();
    let tok_dir = tempfile::tempdir().unwrap();
    let tok_file = tok_dir.path().join("token");
    fs::write(&tok_file, format!("{secret}\n")).unwrap();

    // Unauthenticated open must fail.
    let unauth = thin_cmd()
        .arg("open")
        .args(["--server", server.url()])
        .args(["--project", "auth-proj"])
        .args(["--repo", "auth-repo"])
        .arg(ws.path())
        .output()
        .unwrap();
    assert!(!unauth.status.success());

    // Authenticated open via --token-file must succeed.
    run_json(
        thin_cmd()
            .args(["--json", "--token-file"])
            .arg(&tok_file)
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "auth-proj"])
            .args(["--repo", "auth-repo"])
            .arg(ws.path()),
    );

    // State file on disk must never contain the raw bearer token.
    let state_raw = fs::read_to_string(ws.path().join(".jj-server-thin/state.json")).unwrap();
    assert!(
        !state_raw.contains(secret),
        "state.json must never store raw bearer tokens"
    );

    // Commit with token file succeeds.
    fs::write(ws.path().join("a.txt"), b"authed\n").unwrap();
    let c_json = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "--token-file"])
            .arg(&tok_file)
            .args(["commit", "-m", "authed commit"]),
    );
    assert_eq!(c_json["commit"].as_str().unwrap().len(), 40);
}

#[tokio::test]
async fn large_file_preuploads_via_backend_and_commits_cleanly() {
    let server = testutils::spawn_server().await;
    let ws1 = tempfile::tempdir().unwrap();
    let ws2 = tempfile::tempdir().unwrap();

    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "large-proj"])
            .args(["--repo", "large-repo-1"])
            .arg(ws1.path()),
    );

    // 1.2 MiB file exercises unary BackendService.WriteFile pre-upload (> 1 MiB, <= 4 MiB).
    let med_payload = vec![b'A'; 1_200_000];
    // 4.2 MiB file exercises streaming BackendService.WriteFileStream pre-upload (> 4 MiB).
    let big_payload = vec![b'B'; 4_200_000];
    fs::write(ws1.path().join("medium.bin"), &med_payload).unwrap();
    fs::write(ws1.path().join("huge.bin"), &big_payload).unwrap();
    fs::write(ws1.path().join("small.txt"), b"inline\n").unwrap();

    let commit_json = run_json(thin_cmd().current_dir(ws1.path()).args([
        "--json",
        "commit",
        "-m",
        "commit inline + pre-uploaded large files",
    ]));
    let commit_id = commit_json["commit"].as_str().unwrap().to_string();
    assert_eq!(commit_id.len(), 40);

    // Open a second workspace at the commit and verify all three files materialize intact.
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "large-proj"])
            .args(["--repo", "large-repo-2"])
            .args(["--base", &commit_id])
            .arg(ws2.path()),
    );
    assert_eq!(
        fs::read(ws2.path().join("medium.bin")).unwrap().len(),
        med_payload.len()
    );
    assert_eq!(
        fs::read(ws2.path().join("huge.bin")).unwrap().len(),
        big_payload.len()
    );
    assert_eq!(
        fs::read_to_string(ws2.path().join("small.txt")).unwrap(),
        "inline\n"
    );
}

#[tokio::test]
async fn stateless_sync_and_commit_survive_server_restart() {
    let db_dir = tempfile::tempdir().unwrap();
    let db_path = db_dir.path().join("meta.sqlite");
    let ws = tempfile::tempdir().unwrap();

    // Start SQLite-backed server #1, commit base files, then `sync` a durable snapshot.
    let server1 = testutils::spawn_sqlite_server(&db_path).await;
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server1.url()])
            .args(["--project", "stateless-proj"])
            .args(["--repo", "stateless-repo"])
            .arg(ws.path()),
    );
    fs::write(ws.path().join("base.txt"), b"v1\n").unwrap();
    run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "commit", "-m", "base commit"]),
    );

    fs::write(ws.path().join("synced.txt"), b"durable snapshot\n").unwrap();
    let sync_json = run_json(thin_cmd().current_dir(ws.path()).args(["--json", "sync"]));
    assert_eq!(sync_json["uploaded_changes"], 1);

    // Restart server against the same SQLite DB; with stateless inline_changes there is no
    // volatile buffer or sequence counter to lose.
    drop(server1);
    let server2 = testutils::spawn_sqlite_server(&db_path).await;
    update_state_server_url(ws.path(), server2.url());

    fs::write(ws.path().join("after.txt"), b"post-restart\n").unwrap();
    let c2 = run_json(thin_cmd().current_dir(ws.path()).args([
        "--json",
        "commit",
        "-m",
        "commit across restart",
    ]));
    assert_eq!(c2["commit"].as_str().unwrap().len(), 40);

    let diff_out = thin_cmd()
        .current_dir(ws.path())
        .args(["diff", "-r", "@-", "--name-only"])
        .output()
        .unwrap();
    assert!(diff_out.status.success());
    let diff_str = String::from_utf8_lossy(&diff_out.stdout);
    assert!(
        diff_str.contains("synced.txt"),
        "diff missing synced.txt: {diff_str}"
    );
    assert!(
        diff_str.contains("after.txt"),
        "diff missing after.txt: {diff_str}"
    );
}

#[tokio::test]
async fn reopen_after_dirty_status_preserves_uncommitted_edits() {
    let server = testutils::spawn_server().await;
    let ws = tempfile::tempdir().unwrap();
    let ws2 = tempfile::tempdir().unwrap();

    // Open workspace, write a.txt = "v1", and run `status` (which snapshots "v1" into `@` and
    // clears `state.tree_id`).
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "reopen-proj"])
            .args(["--repo", "reopen-repo"])
            .arg(ws.path()),
    );
    fs::write(ws.path().join("a.txt"), b"v1").unwrap();
    let status_out = thin_cmd()
        .current_dir(ws.path())
        .arg("status")
        .output()
        .unwrap();
    assert!(status_out.status.success());

    // Edit a.txt to same-length "v2" without syncing, then reopen the workspace (with a trailing
    // slash on `--server` to also cover URL normalization).
    fs::write(ws.path().join("a.txt"), b"v2").unwrap();
    let server_with_slash = format!("{}/", server.url());
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", &server_with_slash])
            .args(["--project", "reopen-proj"])
            .args(["--repo", "reopen-repo"])
            .arg(ws.path()),
    );

    // Uncommitted local edit "v2" must not be clobbered by reopen.
    assert_eq!(fs::read_to_string(ws.path().join("a.txt")).unwrap(), "v2");

    // Subsequent commit must still detect the rapid same-length "v2" edit (preserved `last_scan_ns`).
    let commit_json = run_json(thin_cmd().current_dir(ws.path()).args([
        "--json",
        "commit",
        "-m",
        "keep v2 after reopen",
    ]));
    let commit_id = commit_json["commit"].as_str().unwrap().to_string();

    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "reopen-proj"])
            .args(["--repo", "reopen-repo-verify"])
            .args(["--base", &commit_id])
            .arg(ws2.path()),
    );
    assert_eq!(fs::read_to_string(ws2.path().join("a.txt")).unwrap(), "v2");
}

#[tokio::test]
async fn open_validates_state_before_contacting_server_and_rejects_mismatched_workspace() {
    let server = testutils::spawn_server().await;
    let ws = tempfile::tempdir().unwrap();

    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "proj-a"])
            .args(["--repo", "repo-a"])
            .arg(ws.path()),
    );
    fs::write(ws.path().join("from_a.txt"), b"a\n").unwrap();
    let c1 = run_json(thin_cmd().current_dir(ws.path()).args([
        "--json",
        "commit",
        "-m",
        "commit in repo-a",
    ]));
    let c1_id = c1["commit"].as_str().unwrap().to_string();

    // Attempting to open a different repo in the same directory must fail closed.
    let mismatch = thin_cmd()
        .arg("open")
        .args(["--server", server.url()])
        .args(["--project", "proj-a"])
        .args(["--repo", "repo-b"])
        .arg(ws.path())
        .output()
        .unwrap();
    assert!(!mismatch.status.success());
    let stderr = String::from_utf8_lossy(&mismatch.stderr);
    assert!(
        stderr.contains("close") && stderr.contains("clean directory"),
        "unexpected mismatch error: {stderr}"
    );

    // Corrupt state.json must fail before opening a workspace.
    let corrupt_dir = tempfile::tempdir().unwrap();
    fs::create_dir_all(corrupt_dir.path().join(".jj-server-thin")).unwrap();
    fs::write(
        corrupt_dir.path().join(".jj-server-thin/state.json"),
        "{bad",
    )
    .unwrap();
    let corrupt_out = thin_cmd()
        .arg("open")
        .args(["--server", server.url()])
        .args(["--project", "proj-a"])
        .args(["--repo", "repo-c"])
        .arg(corrupt_dir.path())
        .output()
        .unwrap();
    assert!(!corrupt_out.status.success());

    // `--no-checkout` sets `materialized = false`, so a follow-up `open` materializes files.
    let noc_dir = tempfile::tempdir().unwrap();
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .arg("--no-checkout")
            .args(["--server", server.url()])
            .args(["--project", "proj-a"])
            .args(["--repo", "repo-noc"])
            .args(["--base", &c1_id])
            .arg(noc_dir.path()),
    );
    assert!(!noc_dir.path().join("from_a.txt").exists());
    let mat_open = run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "proj-a"])
            .args(["--repo", "repo-noc"])
            .arg(noc_dir.path()),
    );
    assert_eq!(mat_open["checked_out_changes"], 1);
    assert_eq!(
        fs::read_to_string(noc_dir.path().join("from_a.txt")).unwrap(),
        "a\n"
    );
}

#[tokio::test]
async fn clean_query_does_not_advance_wc_commit_id_when_remote_moved() {
    let server = testutils::spawn_server().await;
    let ws1 = tempfile::tempdir().unwrap();
    let ws2 = tempfile::tempdir().unwrap();

    // Open ws1 on `remote-repo/default` and commit `a.txt = "v1\n"`.
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "remote-proj"])
            .args(["--repo", "remote-repo"])
            .arg(ws1.path()),
    );
    fs::write(ws1.path().join("a.txt"), b"v1\n").unwrap();
    run_json(
        thin_cmd()
            .current_dir(ws1.path())
            .args(["--json", "commit", "-m", "v1"]),
    );

    // Open a second directory against the same server workspace and advance `@` remotely.
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "remote-proj"])
            .args(["--repo", "remote-repo"])
            .arg(ws2.path()),
    );
    fs::write(ws2.path().join("a.txt"), b"v2\n").unwrap();
    fs::write(ws2.path().join("remote.txt"), b"from remote\n").unwrap();
    run_json(
        thin_cmd()
            .current_dir(ws2.path())
            .args(["--json", "commit", "-m", "remote v2"]),
    );

    // Running a clean `status` in ws1 must NOT advance ws1's local `wc_commit_id` while disk is
    // still at v1, and should print a stderr note pointing to `open`.
    let status_out = thin_cmd()
        .current_dir(ws1.path())
        .arg("status")
        .output()
        .unwrap();
    assert!(status_out.status.success());
    let stderr = String::from_utf8_lossy(&status_out.stderr);
    assert!(
        stderr.contains("remote @ moved") && stderr.contains("open"),
        "expected remote-move note on stderr, got: {stderr}"
    );

    // Reopening with `--no-checkout` after `@` moved on a materialized workspace must fail closed.
    let noc_fail = thin_cmd()
        .arg("open")
        .arg("--no-checkout")
        .args(["--server", server.url()])
        .args(["--project", "remote-proj"])
        .args(["--repo", "remote-repo"])
        .arg(ws1.path())
        .output()
        .unwrap();
    assert!(!noc_fail.status.success());

    // Running `open` in ws1 must resync disk to remote `@` rather than treating v1 disk files as
    // local edits that revert remote changes.
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "remote-proj"])
            .args(["--repo", "remote-repo"])
            .arg(ws1.path()),
    );
    assert_eq!(
        fs::read_to_string(ws1.path().join("a.txt")).unwrap(),
        "v2\n"
    );
    assert_eq!(
        fs::read_to_string(ws1.path().join("remote.txt")).unwrap(),
        "from remote\n"
    );

    let diff_after = thin_cmd()
        .current_dir(ws1.path())
        .args(["diff", "--name-only"])
        .output()
        .unwrap();
    assert!(diff_after.status.success());
    assert!(
        String::from_utf8_lossy(&diff_after.stdout)
            .trim()
            .is_empty(),
        "resynced workspace must have no spurious diff: {}",
        String::from_utf8_lossy(&diff_after.stdout)
    );
}

#[tokio::test]
async fn incomplete_materialization_guards_commands_and_sync_reports_conflicted_paths() {
    let server = testutils::spawn_server().await;
    let ws = tempfile::tempdir().unwrap();

    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "guard-proj"])
            .args(["--repo", "guard-repo"])
            .arg(ws.path()),
    );

    fs::write(ws.path().join("ok.txt"), b"hello\n").unwrap();
    let sync_json = run_json(thin_cmd().current_dir(ws.path()).args(["--json", "sync"]));
    assert_eq!(sync_json["uploaded_changes"], 1);
    assert_eq!(sync_json["conflicted_paths"].as_array().unwrap().len(), 0);

    // Simulate an interrupted materialization (`wc_commit_id == ""`).
    let state_path = ws.path().join(".jj-server-thin/state.json");
    let mut doc: Value = serde_json::from_str(&fs::read_to_string(&state_path).unwrap()).unwrap();
    doc["wc_commit_id"] = Value::String(String::new());
    doc["materialized"] = Value::Bool(false);
    fs::write(&state_path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();

    for blocked in [
        vec!["status"],
        vec!["sync"],
        vec!["commit", "-m", "blocked"],
        vec!["edit", "@"],
        vec!["squash"],
        vec!["abandon"],
        vec!["restore"],
        vec!["bookmark", "set", "blocked"],
        vec!["checkout", "@"],
        vec!["checkout", "--read-only", "@"],
    ] {
        let out = thin_cmd()
            .current_dir(ws.path())
            .args(&blocked)
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "command {blocked:?} must fail when wc_commit_id is empty"
        );
    }

    // `open` recovers cleanly from incomplete materialization.
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "guard-proj"])
            .args(["--repo", "guard-repo"])
            .arg(ws.path()),
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("ok.txt")).unwrap(),
        "hello\n"
    );

    // `close` must still work even when `wc_commit_id` is empty.
    let mut doc: Value = serde_json::from_str(&fs::read_to_string(&state_path).unwrap()).unwrap();
    doc["wc_commit_id"] = Value::String(String::new());
    fs::write(&state_path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
    let close_json = run_json(thin_cmd().current_dir(ws.path()).args(["--json", "close"]));
    assert_eq!(close_json["closed"], true);
}

#[tokio::test]
async fn interrupted_detached_checkout_recovers_cleanly_via_open() {
    let server = testutils::spawn_server().await;
    let ws = tempfile::tempdir().unwrap();

    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "  rec-proj  "])
            .args(["--repo", "  rec-repo  "])
            .args(["--name", "   "])
            .arg(ws.path()),
    );
    let state_path = ws.path().join(".jj-server-thin/state.json");
    let opened_state: Value =
        serde_json::from_str(&fs::read_to_string(&state_path).unwrap()).unwrap();
    assert_eq!(opened_state["project_id"], "rec-proj");
    assert_eq!(opened_state["repo_id"], "rec-repo");
    assert_eq!(opened_state["workspace_name"], "default");

    // Commit c1 with `base.txt`, then c2 adding `detached_only.txt`, then move `@` back onto c1.
    fs::write(ws.path().join("base.txt"), b"base\n").unwrap();
    let c1_json =
        run_json(
            thin_cmd()
                .current_dir(ws.path())
                .args(["--json", "commit", "-m", "base commit"]),
        );
    let c1_id = c1_json["commit"].as_str().unwrap().to_string();

    fs::write(ws.path().join("detached_only.txt"), b"from detached\n").unwrap();
    fs::write(ws.path().join("base.txt"), b"detached base\n").unwrap();
    let c2_json = run_json(thin_cmd().current_dir(ws.path()).args([
        "--json",
        "commit",
        "-m",
        "detached target commit",
    ]));
    let c2_id = c2_json["commit"].as_str().unwrap().to_string();

    run_json(thin_cmd().current_dir(ws.path()).args([
        "--json",
        "new",
        &c1_id,
        "-m",
        "back on base",
    ]));
    assert!(!ws.path().join("detached_only.txt").exists());
    assert_eq!(
        fs::read_to_string(ws.path().join("base.txt")).unwrap(),
        "base\n"
    );

    // Simulate a crash mid-`checkout --read-only <c2_id>`: partial detached files written on disk,
    // `detached_commit_id` set, `wc_commit_id == ""`, `materialized == false`, and `detached_files`
    // containing previous disk paths unioned with placeholders for target write paths.
    fs::write(ws.path().join("detached_only.txt"), b"partial detached").unwrap();
    fs::create_dir_all(ws.path().join("nested")).unwrap();
    fs::write(ws.path().join("nested/partial.txt"), b"partial nested").unwrap();
    fs::write(ws.path().join("base.txt"), b"half-written").unwrap();

    let mut doc: Value = serde_json::from_str(&fs::read_to_string(&state_path).unwrap()).unwrap();
    let mut detached_files = doc["files"].as_object().cloned().unwrap_or_default();
    let placeholder = serde_json::json!({
        "kind": "file",
        "len": 0,
        "mtime_sec": 0,
        "mtime_nsec": 0,
        "ino": 0,
        "dev": 0,
        "sha256": ""
    });
    detached_files.insert("detached_only.txt".to_string(), placeholder.clone());
    detached_files.insert("nested/partial.txt".to_string(), placeholder);
    doc["wc_commit_id"] = Value::String(String::new());
    doc["materialized"] = Value::Bool(false);
    doc["detached_commit_id"] = Value::String(c2_id);
    doc["detached_tree_id"] = Value::String(String::new());
    doc["detached_files"] = Value::Object(detached_files);
    fs::write(&state_path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();

    // Normal commands and `open --no-checkout` must stay blocked until full `open` resyncs disk.
    for blocked in [
        vec!["status"],
        vec!["sync"],
        vec!["commit", "-m", "blocked"],
        vec!["edit", "@"],
        vec!["squash"],
        vec!["abandon"],
        vec!["restore"],
        vec!["bookmark", "set", "blocked"],
        vec!["checkout", "@"],
        vec!["checkout", "--read-only", "@"],
    ] {
        let out = thin_cmd()
            .current_dir(ws.path())
            .args(&blocked)
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "command {blocked:?} must fail on interrupted detached checkout"
        );
    }
    let noc_out = thin_cmd()
        .arg("open")
        .arg("--no-checkout")
        .args(["--server", server.url()])
        .args(["--project", "rec-proj"])
        .args(["--repo", "rec-repo"])
        .arg(ws.path())
        .output()
        .unwrap();
    assert!(
        !noc_out.status.success(),
        "`open --no-checkout` must remain blocked on interrupted detached checkout"
    );

    // `open` skips the dirty-detached scan, removes partial detached files, and restores `@`.
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", " rec-proj "])
            .args(["--repo", " rec-repo "])
            .args(["--name", ""])
            .arg(ws.path()),
    );
    assert!(!ws.path().join("detached_only.txt").exists());
    assert!(!ws.path().join("nested/partial.txt").exists());
    assert!(!ws.path().join("nested").exists());
    assert_eq!(
        fs::read_to_string(ws.path().join("base.txt")).unwrap(),
        "base\n"
    );

    let recovered: Value = serde_json::from_str(&fs::read_to_string(&state_path).unwrap()).unwrap();
    assert!(recovered.get("detached_commit_id").is_none());
    assert!(!recovered["wc_commit_id"].as_str().unwrap().is_empty());
    assert_eq!(recovered["materialized"], Value::Bool(true));

    let diff_out = thin_cmd()
        .current_dir(ws.path())
        .args(["diff", "--name-only"])
        .output()
        .unwrap();
    assert!(diff_out.status.success());
    assert!(
        String::from_utf8_lossy(&diff_out.stdout).trim().is_empty(),
        "recovered workspace must match @ cleanly: {}",
        String::from_utf8_lossy(&diff_out.stdout)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prevalidation_failure_does_not_mutate_state_json() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use jj_server_common::v1::workspaces_server::{Workspaces, WorkspacesServer};
    use jj_server_common::v1::{
        ChangeEntry, ChangeKind, CheckoutRequest, CheckoutResponse, CloseWorkspaceRequest,
        CloseWorkspaceResponse, OpenWorkspaceRequest, OpenWorkspaceResponse, QueryRequest,
        QueryResponse, ReadBlobRequest, ReadBlobResponse, ReadTreeRequest, ReadTreeResponse,
        RunActionsRequest, RunActionsResponse, WriteChangesRequest, WriteChangesResponse,
    };
    use tonic::{Request, Response, Status};

    struct RejectingMockWorkspaces {
        return_invalid: Arc<AtomicBool>,
    }

    #[tonic::async_trait]
    impl Workspaces for RejectingMockWorkspaces {
        type ReadBlobStream = futures::stream::Empty<Result<ReadBlobResponse, Status>>;

        async fn open_workspace(
            &self,
            request: Request<OpenWorkspaceRequest>,
        ) -> Result<Response<OpenWorkspaceResponse>, Status> {
            let req = request.into_inner();
            let name = if req.name.is_empty() {
                "default"
            } else {
                &req.name
            };
            Ok(Response::new(OpenWorkspaceResponse {
                workspace_id: format!("{}/{name}", req.repo_id),
                wc_commit_id: "a".repeat(40),
                wc_change_id: "z".repeat(32),
                operation_id: "b".repeat(32),
                tree_id: "c".repeat(40),
            }))
        }

        async fn write_changes(
            &self,
            _request: Request<WriteChangesRequest>,
        ) -> Result<Response<WriteChangesResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }

        async fn run_actions(
            &self,
            _request: Request<RunActionsRequest>,
        ) -> Result<Response<RunActionsResponse>, Status> {
            Ok(Response::new(RunActionsResponse {
                operation_id: "d".repeat(32),
                wc_commit_id: "e".repeat(40),
                wc_change_id: "y".repeat(32),
                created_commit_id: String::new(),
                touched_commit_ids: Vec::new(),
                conflicted_paths: Vec::new(),
                working_copy_changes: vec![
                    ChangeEntry {
                        path: "should_not_write.txt".to_string(),
                        kind: ChangeKind::File as i32,
                        content: b"nope".to_vec(),
                        symlink_target: String::new(),
                        executable: false,
                        seq: 0,
                        file_id: Vec::new(),
                    },
                    ChangeEntry {
                        path: "../escape.txt".to_string(),
                        kind: ChangeKind::File as i32,
                        content: b"bad".to_vec(),
                        symlink_target: String::new(),
                        executable: false,
                        seq: 0,
                        file_id: Vec::new(),
                    },
                ],
                output: String::new(),
            }))
        }

        async fn query(
            &self,
            _request: Request<QueryRequest>,
        ) -> Result<Response<QueryResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }

        async fn checkout(
            &self,
            _request: Request<CheckoutRequest>,
        ) -> Result<Response<CheckoutResponse>, Status> {
            let changes = if self.return_invalid.load(Ordering::SeqCst) {
                vec![
                    ChangeEntry {
                        path: "should_not_write.txt".to_string(),
                        kind: ChangeKind::File as i32,
                        content: b"nope".to_vec(),
                        symlink_target: String::new(),
                        executable: false,
                        seq: 0,
                        file_id: Vec::new(),
                    },
                    ChangeEntry {
                        path: "empty_link".to_string(),
                        kind: ChangeKind::Symlink as i32,
                        content: Vec::new(),
                        symlink_target: String::new(),
                        executable: false,
                        seq: 0,
                        file_id: Vec::new(),
                    },
                ]
            } else {
                vec![ChangeEntry {
                    path: "keep.txt".to_string(),
                    kind: ChangeKind::File as i32,
                    content: b"keep\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 0,
                    file_id: Vec::new(),
                }]
            };
            Ok(Response::new(CheckoutResponse {
                commit_id: "f".repeat(40),
                tree_id: "c".repeat(40),
                changes,
            }))
        }

        async fn close_workspace(
            &self,
            _request: Request<CloseWorkspaceRequest>,
        ) -> Result<Response<CloseWorkspaceResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }

        async fn read_tree(
            &self,
            _request: Request<ReadTreeRequest>,
        ) -> Result<Response<ReadTreeResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }

        async fn read_blob(
            &self,
            _request: Request<ReadBlobRequest>,
        ) -> Result<Response<Self::ReadBlobStream>, Status> {
            Err(Status::unimplemented("unused"))
        }
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_url = format!("http://{addr}");
    let return_invalid = Arc::new(AtomicBool::new(true));
    let svc = RejectingMockWorkspaces {
        return_invalid: Arc::clone(&return_invalid),
    };
    let incoming = futures::stream::unfold(listener, |l| async move {
        Some((l.accept().await.map(|(stream, _)| stream), l))
    });
    let server_task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(WorkspacesServer::new(svc))
            .serve_with_incoming(incoming)
            .await;
    });

    // 1. Fresh `open` rejecting an invalid server entry must not create `.jj-server-thin/state.json`.
    let fresh_ws = tempfile::tempdir().unwrap();
    let fresh_open = thin_cmd()
        .arg("open")
        .args(["--server", &server_url])
        .args(["--project", "val-proj"])
        .args(["--repo", "val-repo"])
        .arg(fresh_ws.path())
        .output()
        .unwrap();
    assert!(!fresh_open.status.success());
    assert!(
        !fresh_ws.path().join(".jj-server-thin/state.json").exists(),
        "pre-validation failure on fresh open must not create state.json"
    );
    assert!(!fresh_ws.path().join("should_not_write.txt").exists());

    // 2. Open cleanly, then verify `checkout --read-only` pre-validation failure leaves
    // `state.json` untouched (still attached, not flipped into detached mode).
    return_invalid.store(false, Ordering::SeqCst);
    let ws = tempfile::tempdir().unwrap();
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", &server_url])
            .args(["--project", "val-proj"])
            .args(["--repo", "val-repo"])
            .arg(ws.path()),
    );
    let state_path = ws.path().join(".jj-server-thin/state.json");
    let state_before = fs::read_to_string(&state_path).unwrap();

    return_invalid.store(true, Ordering::SeqCst);
    let co_ro = thin_cmd()
        .current_dir(ws.path())
        .args(["checkout", "--read-only", "target"])
        .output()
        .unwrap();
    assert!(!co_ro.status.success());
    let co_stderr = String::from_utf8_lossy(&co_ro.stderr);
    assert!(
        co_stderr.contains("empty symlink target"),
        "expected empty symlink target error, got: {co_stderr}"
    );
    assert!(
        !ws.path().join("should_not_write.txt").exists(),
        "rejected checkout must not materialize any files"
    );
    assert_eq!(
        fs::read_to_string(&state_path).unwrap(),
        state_before,
        "checkout --read-only pre-validation failure must not mutate state.json or enter detached mode"
    );

    // 3. `run_single_action` (`new`) pre-validation failure must also leave `state.json` untouched.
    let new_out = thin_cmd()
        .current_dir(ws.path())
        .args(["new", "-m", "bad server diff"])
        .output()
        .unwrap();
    assert!(!new_out.status.success());
    assert!(!ws.path().join("should_not_write.txt").exists());
    assert_eq!(
        fs::read_to_string(&state_path).unwrap(),
        state_before,
        "run_single_action pre-validation failure must not mutate state.json"
    );

    server_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn detached_and_readonly_checkout_preserve_pre_rpc_scan_timestamp() {
    use std::io::Write as _;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
    use std::time::Duration;

    use jj_server_common::v1::workspaces_server::{Workspaces, WorkspacesServer};
    use jj_server_common::v1::{
        ChangeEntry, ChangeKind, CheckoutRequest, CheckoutResponse, CloseWorkspaceRequest,
        CloseWorkspaceResponse, OpenWorkspaceRequest, OpenWorkspaceResponse, QueryRequest,
        QueryResponse, ReadBlobRequest, ReadBlobResponse, ReadTreeRequest, ReadTreeResponse,
        RunActionsRequest, RunActionsResponse, WriteChangesRequest, WriteChangesResponse,
    };
    use tonic::metadata::MetadataValue;
    use tonic::{Request, Response, Status};

    struct SlowCheckoutMock {
        initial_open: Arc<AtomicBool>,
        last_rpc_received_ns: Arc<AtomicI64>,
    }

    #[tonic::async_trait]
    impl Workspaces for SlowCheckoutMock {
        type ReadBlobStream = futures::stream::Empty<Result<ReadBlobResponse, Status>>;

        async fn open_workspace(
            &self,
            request: Request<OpenWorkspaceRequest>,
        ) -> Result<Response<OpenWorkspaceResponse>, Status> {
            let req = request.into_inner();
            Ok(Response::new(OpenWorkspaceResponse {
                workspace_id: format!("{}/default", req.repo_id),
                wc_commit_id: "a".repeat(40),
                wc_change_id: "z".repeat(32),
                operation_id: "b".repeat(32),
                tree_id: "c".repeat(40),
            }))
        }

        async fn write_changes(
            &self,
            _request: Request<WriteChangesRequest>,
        ) -> Result<Response<WriteChangesResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }

        async fn run_actions(
            &self,
            _request: Request<RunActionsRequest>,
        ) -> Result<Response<RunActionsResponse>, Status> {
            let now = jj_server_thin::state::current_unix_ns() as i64;
            self.last_rpc_received_ns.store(now, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(120)).await;
            let mut resp = Response::new(RunActionsResponse {
                operation_id: "d".repeat(32),
                wc_commit_id: "e".repeat(40),
                wc_change_id: "y".repeat(32),
                created_commit_id: String::new(),
                touched_commit_ids: Vec::new(),
                conflicted_paths: Vec::new(),
                working_copy_changes: Vec::new(),
                output: String::new(),
            });
            resp.metadata_mut().insert(
                jj_server_thin::rpc::WC_TREE_ID_HEADER,
                MetadataValue::from_static("cccccccccccccccccccccccccccccccccccccccc"),
            );
            Ok(resp)
        }

        async fn query(
            &self,
            _request: Request<QueryRequest>,
        ) -> Result<Response<QueryResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }

        async fn checkout(
            &self,
            _request: Request<CheckoutRequest>,
        ) -> Result<Response<CheckoutResponse>, Status> {
            if self.initial_open.swap(false, Ordering::SeqCst) {
                return Ok(Response::new(CheckoutResponse {
                    commit_id: "a".repeat(40),
                    tree_id: "c".repeat(40),
                    changes: vec![ChangeEntry {
                        path: "keep.txt".to_string(),
                        kind: ChangeKind::File as i32,
                        content: b"aaaa".to_vec(),
                        symlink_target: String::new(),
                        executable: false,
                        seq: 0,
                        file_id: Vec::new(),
                    }],
                }));
            }
            let now = jj_server_thin::state::current_unix_ns() as i64;
            self.last_rpc_received_ns.store(now, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(120)).await;
            // Incremental checkout leaves `keep.txt` untouched on disk.
            Ok(Response::new(CheckoutResponse {
                commit_id: "f".repeat(40),
                tree_id: "c".repeat(40),
                changes: Vec::new(),
            }))
        }

        async fn close_workspace(
            &self,
            _request: Request<CloseWorkspaceRequest>,
        ) -> Result<Response<CloseWorkspaceResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }

        async fn read_tree(
            &self,
            _request: Request<ReadTreeRequest>,
        ) -> Result<Response<ReadTreeResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }

        async fn read_blob(
            &self,
            _request: Request<ReadBlobRequest>,
        ) -> Result<Response<Self::ReadBlobStream>, Status> {
            Err(Status::unimplemented("unused"))
        }
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_url = format!("http://{addr}");
    let last_rpc_received_ns = Arc::new(AtomicI64::new(0));
    let svc = SlowCheckoutMock {
        initial_open: Arc::new(AtomicBool::new(true)),
        last_rpc_received_ns: Arc::clone(&last_rpc_received_ns),
    };
    let incoming = futures::stream::unfold(listener, |l| async move {
        Some((l.accept().await.map(|(stream, _)| stream), l))
    });
    let server_task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(WorkspacesServer::new(svc))
            .serve_with_incoming(incoming)
            .await;
    });

    let ws = tempfile::tempdir().unwrap();
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", &server_url])
            .args(["--project", "racy-proj"])
            .args(["--repo", "racy-repo"])
            .arg(ws.path()),
    );
    let keep_path = ws.path().join("keep.txt");
    // Give `keep.txt` an mtime ahead of every scan below, so it stays inside the racy-mtime
    // window however long the CLI takes to start (a fresh mtime falls out of the 50 ms window
    // when process start-up is slow on a loaded machine). The overwrites below reuse this exact
    // mtime to simulate a same-tick overwrite. The `last_scan_ns <= rpc_ts` checks guard the
    // pre-RPC timestamp itself.
    let orig_mtime = std::time::SystemTime::now() + Duration::from_secs(60);
    {
        let mut f = fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&keep_path)
            .unwrap();
        f.write_all(b"aaaa").unwrap();
        f.set_modified(orig_mtime).unwrap();
    }

    // 1. Slow `checkout --read-only` (120 ms RPC > 50 ms racy window) must persist pre-RPC
    // `scan_start_ns` rather than a post-RPC timestamp.
    run_json(thin_cmd().current_dir(ws.path()).args([
        "--json",
        "checkout",
        "--read-only",
        "target-ro",
    ]));
    let rpc_ts = last_rpc_received_ns.load(Ordering::SeqCst) as i128;
    let state_after_ro = jj_server_thin::state::WorkspaceState::load(ws.path()).unwrap();
    assert!(
        state_after_ro.last_scan_ns <= rpc_ts,
        "checkout --read-only advanced last_scan_ns ({}) past RPC start ({rpc_ts})",
        state_after_ro.last_scan_ns
    );

    // Same-length, same-mtime overwrite on untouched `keep.txt` must still be caught by the
    // preserved racy-mtime window.
    {
        let mut f = fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&keep_path)
            .unwrap();
        f.write_all(b"bbbb").unwrap();
        f.set_modified(orig_mtime).unwrap();
    }
    let dirty_ro = thin_cmd()
        .current_dir(ws.path())
        .args(["checkout", "--read-only", "target-ro-2"])
        .output()
        .unwrap();
    assert!(
        !dirty_ro.status.success(),
        "same-tick overwrite during/after slow checkout --read-only must be detected"
    );

    // Restore clean `keep.txt` before detached -> attached `checkout`, again with a future mtime
    // that differs from the cached one.
    let orig_mtime_2 = orig_mtime + Duration::from_secs(1);
    {
        let mut f = fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&keep_path)
            .unwrap();
        f.write_all(b"aaaa").unwrap();
        f.set_modified(orig_mtime_2).unwrap();
    }

    // 2. Slow detached -> attached `checkout` must also persist pre-RPC `scan_start_ns`.
    run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "checkout", "target-attach"]),
    );
    let rpc_ts_2 = last_rpc_received_ns.load(Ordering::SeqCst) as i128;
    let state_after_attach = jj_server_thin::state::WorkspaceState::load(ws.path()).unwrap();
    assert!(!state_after_attach.is_detached());
    assert!(
        state_after_attach.last_scan_ns <= rpc_ts_2,
        "detached checkout advanced last_scan_ns ({}) past RPC start ({rpc_ts_2})",
        state_after_attach.last_scan_ns
    );

    // Same-length, same-mtime overwrite on untouched `keep.txt` must still be caught by
    // `scan_workspace`.
    {
        let mut f = fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&keep_path)
            .unwrap();
        f.write_all(b"cccc").unwrap();
        f.set_modified(orig_mtime_2).unwrap();
    }
    let scan = jj_server_thin::sync::scan_workspace(ws.path(), &state_after_attach).unwrap();
    assert_eq!(scan.changes.len(), 1);
    assert_eq!(scan.changes[0].path, "keep.txt");
    assert_eq!(scan.changes[0].content, b"cccc");

    server_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_batch_prevalidation_and_incremental_progress_persistence() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use jj_server_common::v1::workspaces_server::{Workspaces, WorkspacesServer};
    use jj_server_common::v1::{
        Action, ChangeEntry, ChangeKind, CheckoutRequest, CheckoutResponse, CloseWorkspaceRequest,
        CloseWorkspaceResponse, CommitAction, OpenWorkspaceRequest, OpenWorkspaceResponse,
        QueryRequest, QueryResponse, ReadBlobRequest, ReadBlobResponse, ReadTreeRequest,
        ReadTreeResponse, RunActionsRequest, RunActionsResponse, WriteChangesRequest,
        WriteChangesResponse, action,
    };
    use tonic::metadata::MetadataValue;
    use tonic::{Request, Response, Status};

    #[derive(Debug)]
    struct RecordedActionCall {
        action_count: usize,
        paths: Vec<String>,
        expected_wc_commit_id: String,
    }

    #[derive(Clone)]
    struct BatchMock {
        run_actions_calls: Arc<Mutex<Vec<RecordedActionCall>>>,
        query_calls: Arc<AtomicUsize>,
        query_expected_wcs: Arc<Mutex<Vec<String>>>,
        fail_non_empty_action_once: Arc<AtomicUsize>,
        fail_query: Arc<AtomicUsize>,
        snapshot_counter: Arc<AtomicUsize>,
    }

    #[tonic::async_trait]
    impl Workspaces for BatchMock {
        type ReadBlobStream = futures::stream::Empty<Result<ReadBlobResponse, Status>>;

        async fn open_workspace(
            &self,
            request: Request<OpenWorkspaceRequest>,
        ) -> Result<Response<OpenWorkspaceResponse>, Status> {
            let req = request.into_inner();
            Ok(Response::new(OpenWorkspaceResponse {
                workspace_id: format!("{}/default", req.repo_id),
                wc_commit_id: "a".repeat(40),
                wc_change_id: "z".repeat(32),
                operation_id: "b".repeat(32),
                tree_id: "c".repeat(40),
            }))
        }

        async fn write_changes(
            &self,
            _request: Request<WriteChangesRequest>,
        ) -> Result<Response<WriteChangesResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }

        async fn run_actions(
            &self,
            request: Request<RunActionsRequest>,
        ) -> Result<Response<RunActionsResponse>, Status> {
            let req = request.into_inner();
            let paths: Vec<String> = req.inline_changes.iter().map(|c| c.path.clone()).collect();
            self.run_actions_calls
                .lock()
                .unwrap()
                .push(RecordedActionCall {
                    action_count: req.actions.len(),
                    paths,
                    expected_wc_commit_id: req.expected_wc_commit_id,
                });

            if !req.actions.is_empty() && self.fail_non_empty_action_once.load(Ordering::SeqCst) > 0
            {
                self.fail_non_empty_action_once
                    .fetch_sub(1, Ordering::SeqCst);
                return Err(Status::unavailable("simulated final action failure"));
            }

            let n = self.snapshot_counter.fetch_add(1, Ordering::SeqCst) + 1;
            let hex_digit = char::from_digit((n % 16) as u32, 16).unwrap();
            let wc_commit_id = hex_digit.to_string().repeat(40);
            let wc_change_id = hex_digit.to_string().repeat(32);
            let operation_id = format!("{:032x}", n);
            let tree_id = format!("{:040x}", n);
            let mut resp = Response::new(RunActionsResponse {
                operation_id,
                wc_commit_id,
                wc_change_id,
                created_commit_id: if req.actions.is_empty() {
                    String::new()
                } else {
                    "9".repeat(40)
                },
                touched_commit_ids: Vec::new(),
                conflicted_paths: Vec::new(),
                working_copy_changes: Vec::new(),
                output: String::new(),
            });
            resp.metadata_mut().insert(
                jj_server_thin::rpc::WC_TREE_ID_HEADER,
                MetadataValue::try_from(tree_id).unwrap(),
            );
            Ok(resp)
        }

        async fn query(
            &self,
            request: Request<QueryRequest>,
        ) -> Result<Response<QueryResponse>, Status> {
            self.query_calls.fetch_add(1, Ordering::SeqCst);
            self.query_expected_wcs
                .lock()
                .unwrap()
                .push(request.into_inner().expected_wc_commit_id);
            if self.fail_query.load(Ordering::SeqCst) > 0 {
                self.fail_query.fetch_sub(1, Ordering::SeqCst);
                return Err(Status::invalid_argument("simulated query failure"));
            }
            Ok(Response::new(QueryResponse {
                output: "clean\n".to_string(),
                exit_code: 0,
                wc_commit_id: "e".repeat(40),
                operation_id: "f".repeat(32),
                resolved_commit_ids: Vec::new(),
                truncated: false,
            }))
        }

        async fn checkout(
            &self,
            _request: Request<CheckoutRequest>,
        ) -> Result<Response<CheckoutResponse>, Status> {
            Ok(Response::new(CheckoutResponse {
                commit_id: "a".repeat(40),
                tree_id: "c".repeat(40),
                changes: vec![ChangeEntry {
                    path: "a_del.txt".to_string(),
                    kind: ChangeKind::File as i32,
                    content: b"delete me\n".to_vec(),
                    symlink_target: String::new(),
                    executable: false,
                    seq: 0,
                    file_id: Vec::new(),
                }],
            }))
        }

        async fn close_workspace(
            &self,
            _request: Request<CloseWorkspaceRequest>,
        ) -> Result<Response<CloseWorkspaceResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }

        async fn read_tree(
            &self,
            _request: Request<ReadTreeRequest>,
        ) -> Result<Response<ReadTreeResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }

        async fn read_blob(
            &self,
            _request: Request<ReadBlobRequest>,
        ) -> Result<Response<Self::ReadBlobStream>, Status> {
            Err(Status::unimplemented("unused"))
        }
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_url = format!("http://{addr}");
    let run_actions_calls = Arc::new(Mutex::new(Vec::new()));
    let query_calls = Arc::new(AtomicUsize::new(0));
    let query_expected_wcs = Arc::new(Mutex::new(Vec::new()));
    let fail_non_empty_action_once = Arc::new(AtomicUsize::new(1));
    let fail_query = Arc::new(AtomicUsize::new(1));
    let svc = BatchMock {
        run_actions_calls: Arc::clone(&run_actions_calls),
        query_calls: Arc::clone(&query_calls),
        query_expected_wcs: Arc::clone(&query_expected_wcs),
        fail_non_empty_action_once: Arc::clone(&fail_non_empty_action_once),
        fail_query: Arc::clone(&fail_query),
        snapshot_counter: Arc::new(AtomicUsize::new(0)),
    };
    let incoming = futures::stream::unfold(listener, |l| async move {
        Some((l.accept().await.map(|(stream, _)| stream), l))
    });
    let server_task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(WorkspacesServer::new(svc))
            .serve_with_incoming(incoming)
            .await;
    });

    let ws = tempfile::tempdir().unwrap();
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", &server_url])
            .args(["--project", "batch-proj"])
            .args(["--repo", "batch-repo"])
            .arg(ws.path()),
    );
    let state_path = ws.path().join(".jj-server-thin/state.json");
    let state_initial = fs::read_to_string(&state_path).unwrap();

    // Delete `a_del.txt` and write 5 x 900 KiB files (~4.5 MiB total, each <= 1 MiB inline cap)
    // so under `--max-message-bytes 4194304` (~3.94 MiB request cap) the batch splits across
    // pre-snapshot chunk 0 (`a_del.txt`, `f0.bin`..`f3.bin`) and final chunk (`f4.bin`).
    fs::remove_file(ws.path().join("a_del.txt")).unwrap();
    let chunk_payload = vec![b'x'; 900 * 1024];
    for i in 0..5 {
        fs::write(ws.path().join(format!("f{i}.bin")), &chunk_payload).unwrap();
    }

    // 1. Invalid query command must fail BEFORE sending chunk 0 or mutating state.json.
    let bad_query = thin_cmd()
        .current_dir(ws.path())
        .args(["--max-message-bytes", "4194304", "query", "bogus-cmd"])
        .output()
        .unwrap();
    assert!(!bad_query.status.success());
    assert!(
        String::from_utf8_lossy(&bad_query.stderr).contains("unsupported query command"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&bad_query.stderr)
    );
    assert!(
        run_actions_calls.lock().unwrap().is_empty(),
        "invalid query must not send pre-snapshot chunks"
    );
    assert_eq!(query_calls.load(Ordering::SeqCst), 0);
    assert_eq!(fs::read_to_string(&state_path).unwrap(), state_initial);

    // 2. Oversize final RunActions / Query request via ThinClient must also fail BEFORE chunk 0.
    let mut client = jj_server_thin::rpc::ThinClient::connect(
        &server_url,
        jj_server_thin::auth::AuthInterceptor::default(),
        4 * 1024 * 1024,
    )
    .await
    .unwrap();
    let multi_entries: Vec<ChangeEntry> = (0..5)
        .map(|i| ChangeEntry {
            path: format!("f{i}.bin"),
            kind: ChangeKind::File as i32,
            content: chunk_payload.clone(),
            symlink_target: String::new(),
            executable: false,
            seq: 0,
            file_id: Vec::new(),
        })
        .collect();
    let oversize_action = Action {
        action: Some(action::Action::Commit(CommitAction {
            message: "m".repeat(4 * 1024 * 1024),
            paths: Vec::new(),
        })),
    };
    let err_act = client
        .run_actions(
            "batch-proj",
            "batch-repo/default",
            multi_entries.clone(),
            vec![oversize_action],
            None,
        )
        .await
        .unwrap_err();
    assert!(err_act.to_string().contains("exceeds max request size"));

    let err_qry = client
        .query(
            "batch-proj",
            "batch-repo/default",
            multi_entries,
            jj_server_thin::rpc::QueryParams {
                command: "revset".to_string(),
                args: vec!["r".repeat(4 * 1024 * 1024)],
                max_bytes: 0,
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(err_qry.to_string().contains("exceeds max request size"));
    assert!(
        run_actions_calls.lock().unwrap().is_empty(),
        "oversize final request must not send pre-snapshot chunks"
    );
    assert_eq!(query_calls.load(Ordering::SeqCst), 0);

    // 3. Multi-batch `commit` where chunk 0 succeeds and final `Commit` fails must persist
    // chunk 0's `wc_commit_id`, `operation_id`, `tree_id`, and committed paths into state.json.
    let failed_commit = thin_cmd()
        .current_dir(ws.path())
        .args([
            "--max-message-bytes",
            "4194304",
            "commit",
            "-m",
            "will fail on final",
        ])
        .output()
        .unwrap();
    assert!(!failed_commit.status.success());
    {
        let calls = run_actions_calls.lock().unwrap();
        assert_eq!(calls.len(), 2, "expected chunk 0 + final RPC: {calls:?}");
        assert_eq!(calls[0].expected_wc_commit_id, "a".repeat(40));
        assert_eq!(
            calls[1].expected_wc_commit_id,
            "1".repeat(40),
            "final RunActions must chain wc_commit_id returned by snapshot chunk 0"
        );
    }

    let state_after_chunk0 = jj_server_thin::state::WorkspaceState::load(ws.path()).unwrap();
    assert_eq!(state_after_chunk0.wc_commit_id, "1".repeat(40));
    assert_eq!(state_after_chunk0.operation_id, format!("{:032x}", 1));
    assert_eq!(state_after_chunk0.tree_id, format!("{:040x}", 1));
    assert!(
        !state_after_chunk0.files.contains_key("a_del.txt"),
        "deleted path committed in chunk 0 must be removed from state.files"
    );
    for i in 0..4 {
        assert!(
            state_after_chunk0.files.contains_key(&format!("f{i}.bin")),
            "chunk 0 path f{i}.bin must be persisted in state.files"
        );
    }
    assert!(
        !state_after_chunk0.files.contains_key("f4.bin"),
        "uncommitted final-chunk path f4.bin must remain absent from state.files"
    );

    // Retrying `commit` must upload ONLY the remaining uncommitted `f4.bin`.
    run_actions_calls.lock().unwrap().clear();
    run_json(thin_cmd().current_dir(ws.path()).args([
        "--json",
        "--max-message-bytes",
        "4194304",
        "commit",
        "-m",
        "retry commit",
    ]));
    {
        let calls = run_actions_calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "retry should fit in 1 RPC: {calls:?}");
        assert_eq!(calls[0].action_count, 1);
        assert_eq!(calls[0].paths, vec!["f4.bin".to_string()]);
        assert_eq!(calls[0].expected_wc_commit_id, "1".repeat(40));
    }

    // 4. Multi-batch `status` (Query) where chunk 0 succeeds and final `Query` fails must also
    // persist chunk 0 progress so retry uploads only the uncommitted tail.
    for i in 0..5 {
        fs::write(ws.path().join(format!("q{i}.bin")), &chunk_payload).unwrap();
    }
    run_actions_calls.lock().unwrap().clear();
    let failed_query = thin_cmd()
        .current_dir(ws.path())
        .args(["--max-message-bytes", "4194304", "status"])
        .output()
        .unwrap();
    assert!(!failed_query.status.success());
    {
        let calls = run_actions_calls.lock().unwrap();
        assert_eq!(
            calls.len(),
            1,
            "expected 1 pre-query snapshot chunk: {calls:?}"
        );
        assert_eq!(calls[0].expected_wc_commit_id, "2".repeat(40));
        let q_wcs = query_expected_wcs.lock().unwrap();
        assert_eq!(
            q_wcs.as_slice(),
            &["3".repeat(40)],
            "final Query must chain wc_commit_id returned by pre-query snapshot chunk"
        );
    }

    let state_after_q_chunk0 = jj_server_thin::state::WorkspaceState::load(ws.path()).unwrap();
    assert_eq!(state_after_q_chunk0.wc_commit_id, "3".repeat(40));
    assert_eq!(state_after_q_chunk0.operation_id, format!("{:032x}", 3));
    for i in 0..4 {
        assert!(
            state_after_q_chunk0
                .files
                .contains_key(&format!("q{i}.bin"))
        );
    }
    assert!(!state_after_q_chunk0.files.contains_key("q4.bin"));

    server_task.abort();
}

#[tokio::test]
async fn open_refuses_to_clobber_dirty_edits_when_remote_moved_unless_forced() {
    let server = testutils::spawn_server().await;
    let ws1 = tempfile::tempdir().unwrap();
    let ws2 = tempfile::tempdir().unwrap();

    // Open ws1 and commit initial v1.
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "force-proj"])
            .args(["--repo", "force-repo"])
            .arg(ws1.path()),
    );
    fs::write(ws1.path().join("a.txt"), b"v1\n").unwrap();
    fs::write(ws1.path().join("removed_clean.txt"), b"gone in v2\n").unwrap();
    fs::write(ws1.path().join("removed_dirty.txt"), b"also gone in v2\n").unwrap();
    run_json(
        thin_cmd()
            .current_dir(ws1.path())
            .args(["--json", "commit", "-m", "v1"]),
    );

    // Advance remote `@` from ws2, including deleting tracked files remotely.
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "force-proj"])
            .args(["--repo", "force-repo"])
            .arg(ws2.path()),
    );
    fs::write(ws2.path().join("a.txt"), b"v2\n").unwrap();
    fs::write(ws2.path().join("remote.txt"), b"from remote\n").unwrap();
    fs::remove_file(ws2.path().join("removed_clean.txt")).unwrap();
    fs::remove_file(ws2.path().join("removed_dirty.txt")).unwrap();
    run_json(
        thin_cmd()
            .current_dir(ws2.path())
            .args(["--json", "commit", "-m", "remote v2"]),
    );

    // Make uncommitted local edits in ws1 (including to a remotely deleted file) while remote `@` moved.
    fs::write(ws1.path().join("a.txt"), b"local dirty edit\n").unwrap();
    fs::write(
        ws1.path().join("removed_dirty.txt"),
        b"local edit on remotely deleted file\n",
    )
    .unwrap();
    let state_path = ws1.path().join(".jj-server-thin/state.json");
    let state_before = fs::read_to_string(&state_path).unwrap();

    // `open` without `--force` must fail closed without touching disk or state.json.
    let refused = thin_cmd()
        .arg("open")
        .args(["--server", server.url()])
        .args(["--project", "force-proj"])
        .args(["--repo", "force-repo"])
        .arg(ws1.path())
        .output()
        .unwrap();
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr.contains("uncommitted local change") && stderr.contains("--force"),
        "expected dirty-edit refusal mentioning --force, got: {stderr}"
    );
    assert_eq!(
        fs::read_to_string(ws1.path().join("a.txt")).unwrap(),
        "local dirty edit\n"
    );
    assert_eq!(
        fs::read_to_string(ws1.path().join("removed_clean.txt")).unwrap(),
        "gone in v2\n"
    );
    assert_eq!(
        fs::read_to_string(ws1.path().join("removed_dirty.txt")).unwrap(),
        "local edit on remotely deleted file\n"
    );
    assert!(!ws1.path().join("remote.txt").exists());
    assert_eq!(fs::read_to_string(&state_path).unwrap(), state_before);

    // `open --force` must overwrite tracked edits, remove remotely deleted files, and resync to remote `@`.
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .arg("--force")
            .args(["--server", server.url()])
            .args(["--project", "force-proj"])
            .args(["--repo", "force-repo"])
            .arg(ws1.path()),
    );
    assert_eq!(
        fs::read_to_string(ws1.path().join("a.txt")).unwrap(),
        "v2\n"
    );
    assert_eq!(
        fs::read_to_string(ws1.path().join("remote.txt")).unwrap(),
        "from remote\n"
    );
    assert!(
        !ws1.path().join("removed_clean.txt").exists(),
        "remotely deleted clean file must be removed on `open --force`"
    );
    assert!(
        !ws1.path().join("removed_dirty.txt").exists(),
        "remotely deleted locally-modified file must be removed on `open --force`"
    );
    let diff_out = thin_cmd()
        .current_dir(ws1.path())
        .args(["diff", "--name-only"])
        .output()
        .unwrap();
    assert!(diff_out.status.success());
    assert!(
        String::from_utf8_lossy(&diff_out.stdout).trim().is_empty(),
        "forced open should match remote @ cleanly: {}",
        String::from_utf8_lossy(&diff_out.stdout)
    );

    // Incomplete materialization (`wc_commit_id == ""`) must still recover unconditionally
    // without `--force` even if files on disk were partially written or modified.
    fs::write(ws1.path().join("a.txt"), b"partial crash write\n").unwrap();
    let mut doc: Value = serde_json::from_str(&fs::read_to_string(&state_path).unwrap()).unwrap();
    doc["wc_commit_id"] = Value::String(String::new());
    doc["materialized"] = Value::Bool(false);
    fs::write(&state_path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();

    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "force-proj"])
            .args(["--repo", "force-repo"])
            .arg(ws1.path()),
    );
    assert_eq!(
        fs::read_to_string(ws1.path().join("a.txt")).unwrap(),
        "v2\n"
    );
}

#[tokio::test]
async fn stale_wc_blocks_mutations_and_dirty_queries_without_reverting_remote_edits() {
    let server = testutils::spawn_server().await;
    let ws1 = tempfile::tempdir().unwrap();
    let ws2 = tempfile::tempdir().unwrap();

    // Open ws1 on `stale-repo/default` and commit `a.txt = "v1\n"`.
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "stale-proj"])
            .args(["--repo", "stale-repo"])
            .arg(ws1.path()),
    );
    fs::write(ws1.path().join("a.txt"), b"v1\n").unwrap();
    run_json(
        thin_cmd()
            .current_dir(ws1.path())
            .args(["--json", "commit", "-m", "v1"]),
    );

    // Advance remote `@` from ws2: edit `a.txt` and add `remote.txt`.
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "stale-proj"])
            .args(["--repo", "stale-repo"])
            .arg(ws2.path()),
    );
    fs::write(ws2.path().join("a.txt"), b"v2\n").unwrap();
    fs::write(ws2.path().join("remote.txt"), b"from remote\n").unwrap();
    let remote_c =
        run_json(
            thin_cmd()
                .current_dir(ws2.path())
                .args(["--json", "commit", "-m", "remote v2"]),
        );
    let remote_wc = remote_c["wc_commit_id"].as_str().unwrap().to_string();

    let state_path = ws1.path().join(".jj-server-thin/state.json");
    let wc_before = jj_server_thin::state::WorkspaceState::load(ws1.path())
        .unwrap()
        .wc_commit_id;
    assert_ne!(wc_before, remote_wc);

    // 0. A clean read-only `status` against the moved remote `@` must succeed (emitting a resync
    //    note) WITHOUT advancing `state.json`'s `wc_commit_id`, so subsequent mutations still fail
    //    closed until the workspace explicitly resyncs.
    let clean_status = thin_cmd()
        .current_dir(ws1.path())
        .arg("status")
        .output()
        .unwrap();
    assert!(
        clean_status.status.success(),
        "clean status on moved remote @ must succeed: {}",
        String::from_utf8_lossy(&clean_status.stderr)
    );
    let clean_status_stderr = String::from_utf8_lossy(&clean_status.stderr);
    assert!(
        clean_status_stderr.contains("remote @ moved")
            && clean_status_stderr.contains("jj-server-thin open"),
        "expected remote-moved resync note on stderr, got: {clean_status_stderr}"
    );
    let wc_after_clean_status = jj_server_thin::state::WorkspaceState::load(ws1.path())
        .unwrap()
        .wc_commit_id;
    assert_eq!(
        wc_after_clean_status, wc_before,
        "clean Query must not advance state.wc_commit_id to moved remote @"
    );
    let state_before = fs::read_to_string(&state_path).unwrap();

    // 1. Even with a clean local disk (and after a clean `status`), mutating commands on a stale
    //    `@` must still fail closed so `state.json` never advances without updating disk.
    for clean_mut in [
        vec!["describe", "-m", "stale clean describe"],
        vec!["commit", "-m", "stale clean commit"],
        vec!["edit", "@-"],
        vec!["squash"],
        vec!["abandon"],
        vec!["restore"],
        vec!["bookmark", "set", "stale-bm"],
    ] {
        let out = thin_cmd()
            .current_dir(ws1.path())
            .args(&clean_mut)
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "stale clean command {clean_mut:?} must fail"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("working copy is stale") && stderr.contains("jj-server-thin open"),
            "unexpected stale error for {clean_mut:?}: {stderr}"
        );
        assert_eq!(fs::read_to_string(&state_path).unwrap(), state_before);
    }

    // 2. With a local edit (`b.txt`), every dirty query and mutation must fail closed without
    //    advancing `state.json`, losing local `b.txt`, or touching remote `@`.
    fs::write(ws1.path().join("b.txt"), b"local work\n").unwrap();
    for dirty_cmd in [
        vec!["status"],
        vec!["diff", "--name-only"],
        vec!["sync"],
        vec!["commit", "-m", "stale dirty commit"],
        vec!["describe", "-m", "stale dirty describe"],
    ] {
        let out = thin_cmd()
            .current_dir(ws1.path())
            .args(&dirty_cmd)
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "stale dirty command {dirty_cmd:?} must fail"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("working copy is stale") && stderr.contains("jj-server-thin open"),
            "unexpected stale error for {dirty_cmd:?}: {stderr}"
        );
        assert_eq!(
            fs::read_to_string(&state_path).unwrap(),
            state_before,
            "{dirty_cmd:?} must not mutate state.json on stale rejection"
        );
        assert_eq!(
            fs::read_to_string(ws1.path().join("b.txt")).unwrap(),
            "local work\n"
        );
    }

    // 3. `open` without `--force` refuses because `b.txt` is uncommitted; `open --force`
    //    resyncs disk to remote `@` without reverting `a.txt` or deleting `remote.txt`.
    let refused_open = thin_cmd()
        .arg("open")
        .args(["--server", server.url()])
        .args(["--project", "stale-proj"])
        .args(["--repo", "stale-repo"])
        .arg(ws1.path())
        .output()
        .unwrap();
    assert!(!refused_open.status.success());

    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .arg("--force")
            .args(["--server", server.url()])
            .args(["--project", "stale-proj"])
            .args(["--repo", "stale-repo"])
            .arg(ws1.path()),
    );
    assert_eq!(
        fs::read_to_string(ws1.path().join("a.txt")).unwrap(),
        "v2\n"
    );
    assert_eq!(
        fs::read_to_string(ws1.path().join("remote.txt")).unwrap(),
        "from remote\n"
    );
    assert_eq!(
        fs::read_to_string(ws1.path().join("b.txt")).unwrap(),
        "local work\n",
        "`open --force` must preserve untracked local files"
    );

    // Committing `b.txt` after resync keeps both remote edits (`a.txt = v2`, `remote.txt`) intact.
    let c3 = run_json(thin_cmd().current_dir(ws1.path()).args([
        "--json",
        "commit",
        "-m",
        "add b after resync",
    ]));
    let c3_id = c3["commit"].as_str().unwrap().to_string();
    let ws3 = tempfile::tempdir().unwrap();
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "stale-proj"])
            .args(["--repo", "stale-verify-repo"])
            .args(["--base", &c3_id])
            .arg(ws3.path()),
    );
    assert_eq!(
        fs::read_to_string(ws3.path().join("a.txt")).unwrap(),
        "v2\n"
    );
    assert_eq!(
        fs::read_to_string(ws3.path().join("remote.txt")).unwrap(),
        "from remote\n"
    );
    assert_eq!(
        fs::read_to_string(ws3.path().join("b.txt")).unwrap(),
        "local work\n"
    );
}

#[tokio::test]
async fn open_force_reconciles_disk_even_when_wc_commit_id_matches() {
    let server = testutils::spawn_server().await;
    let ws = tempfile::tempdir().unwrap();

    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "same-force-proj"])
            .args(["--repo", "same-force-repo"])
            .arg(ws.path()),
    );
    fs::write(ws.path().join("a.txt"), b"v1\n").unwrap();
    fs::write(ws.path().join("keep.txt"), b"keep\n").unwrap();
    run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "commit", "-m", "initial"]),
    );

    // Modify `a.txt` and delete `keep.txt` locally while `state.wc_commit_id` still equals `@`.
    fs::write(ws.path().join("a.txt"), b"local drift\n").unwrap();
    fs::remove_file(ws.path().join("keep.txt")).unwrap();

    // `open --no-checkout --force` is contradictory and rejected upfront.
    let conflict = thin_cmd()
        .arg("open")
        .args(["--no-checkout", "--force"])
        .args(["--server", server.url()])
        .args(["--project", "same-force-proj"])
        .args(["--repo", "same-force-repo"])
        .arg(ws.path())
        .output()
        .unwrap();
    assert!(!conflict.status.success());

    // Plain `open` on the same `@` preserves uncommitted local edits.
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "same-force-proj"])
            .args(["--repo", "same-force-repo"])
            .arg(ws.path()),
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("a.txt")).unwrap(),
        "local drift\n"
    );
    assert!(!ws.path().join("keep.txt").exists());

    // `open --force` on the same `@` must bypass the same-commit fast path and resync disk.
    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .arg("--force")
            .args(["--server", server.url()])
            .args(["--project", "same-force-proj"])
            .args(["--repo", "same-force-repo"])
            .arg(ws.path()),
    );
    assert_eq!(fs::read_to_string(ws.path().join("a.txt")).unwrap(), "v1\n");
    assert_eq!(
        fs::read_to_string(ws.path().join("keep.txt")).unwrap(),
        "keep\n"
    );

    let diff_out = thin_cmd()
        .current_dir(ws.path())
        .args(["diff", "--name-only"])
        .output()
        .unwrap();
    assert!(diff_out.status.success());
    assert!(
        String::from_utf8_lossy(&diff_out.stdout).trim().is_empty(),
        "forced open on same @ must leave disk clean: {}",
        String::from_utf8_lossy(&diff_out.stdout)
    );
}

fn update_state_server_url(ws: &Path, new_url: &str) {
    let state_path = ws.join(".jj-server-thin/state.json");
    let mut doc: Value = serde_json::from_str(&fs::read_to_string(&state_path).unwrap()).unwrap();
    doc["server_url"] = Value::String(new_url.to_string());
    fs::write(&state_path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
}

#[tokio::test]
async fn edit_command_attached_and_reattaches_from_detached_readonly() {
    let server = testutils::spawn_server().await;
    let ws = tempfile::tempdir().unwrap();

    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "edit-proj"])
            .args(["--repo", "edit-repo"])
            .arg(ws.path()),
    );

    fs::write(ws.path().join("a.txt"), b"v1\n").unwrap();
    let c1 = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "commit", "-m", "c1"]),
    );
    let c1_id = c1["commit"].as_str().unwrap().to_string();

    fs::write(ws.path().join("a.txt"), b"v2\n").unwrap();
    fs::write(ws.path().join("only_c2.txt"), b"c2\n").unwrap();
    let c2 = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "commit", "-m", "c2"]),
    );
    let c2_id = c2["commit"].as_str().unwrap().to_string();

    // Attached plain-text `edit <c1>` switches `@` and materializes c1's tree on disk.
    let edit_c1 = thin_cmd()
        .current_dir(ws.path())
        .args(["edit", &c1_id])
        .output()
        .unwrap();
    assert!(
        edit_c1.status.success(),
        "edit c1 failed: {}",
        String::from_utf8_lossy(&edit_c1.stderr)
    );
    assert!(
        String::from_utf8_lossy(&edit_c1.stdout).contains("Working copy"),
        "unexpected plain edit output: {}",
        String::from_utf8_lossy(&edit_c1.stdout)
    );
    assert_eq!(fs::read_to_string(ws.path().join("a.txt")).unwrap(), "v1\n");
    assert!(!ws.path().join("only_c2.txt").exists());

    // Attached JSON `edit <c2>` brings back c2's files.
    let edit_c2 = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "edit", &c2_id]),
    );
    assert_eq!(edit_c2["wc_commit_id"], c2_id);
    assert_eq!(fs::read_to_string(ws.path().join("a.txt")).unwrap(), "v2\n");
    assert_eq!(
        fs::read_to_string(ws.path().join("only_c2.txt")).unwrap(),
        "c2\n"
    );

    // Enter detached read-only mode at c1, confirm dirty edit blocks `edit`, then reattach via `edit`.
    run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "checkout", "--read-only", &c1_id]),
    );
    assert_eq!(fs::read_to_string(ws.path().join("a.txt")).unwrap(), "v1\n");
    assert!(!ws.path().join("only_c2.txt").exists());

    fs::write(ws.path().join("a.txt"), b"dirty detached\n").unwrap();
    let dirty_edit = thin_cmd()
        .current_dir(ws.path())
        .args(["edit", &c2_id])
        .output()
        .unwrap();
    assert!(!dirty_edit.status.success());
    assert!(
        String::from_utf8_lossy(&dirty_edit.stderr).contains("detached read-only workspace"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&dirty_edit.stderr)
    );

    // Restore clean detached tree, then reattach onto c2 via `edit <c2>`.
    fs::write(ws.path().join("a.txt"), b"v1\n").unwrap();
    let reattach = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "edit", &c2_id]),
    );
    assert_eq!(reattach["wc_commit_id"], c2_id);
    assert_eq!(fs::read_to_string(ws.path().join("a.txt")).unwrap(), "v2\n");
    assert_eq!(
        fs::read_to_string(ws.path().join("only_c2.txt")).unwrap(),
        "c2\n"
    );
    let state = jj_server_thin::state::WorkspaceState::load(ws.path()).unwrap();
    assert!(!state.is_detached());

    // Detach at c2 and reattach onto c1 via `edit <c1>` (verifies deletion of c2-only files).
    run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "checkout", "--read-only", &c2_id]),
    );
    let reattach_c1 = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "edit", &c1_id]),
    );
    assert_eq!(reattach_c1["wc_commit_id"], c1_id);
    assert_eq!(fs::read_to_string(ws.path().join("a.txt")).unwrap(), "v1\n");
    assert!(!ws.path().join("only_c2.txt").exists());
    // Mutating command succeeds after reattach.
    run_json(thin_cmd().current_dir(ws.path()).args([
        "--json",
        "describe",
        "-m",
        "c1 after reattach",
    ]));
}

#[tokio::test]
async fn squash_command_default_from_into_keep_emptied_and_paths() {
    let server = testutils::spawn_server().await;
    let ws = tempfile::tempdir().unwrap();

    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "squash-proj"])
            .args(["--repo", "squash-repo"])
            .arg(ws.path()),
    );

    fs::write(ws.path().join("base.txt"), b"base\n").unwrap();
    let c1 =
        run_json(
            thin_cmd()
                .current_dir(ws.path())
                .args(["--json", "commit", "-m", "base commit"]),
        );
    let c1_id = c1["commit"].as_str().unwrap().to_string();

    // 1. Default `squash` moves `@` into `@-` (plain text output).
    fs::write(ws.path().join("base.txt"), b"base+squashed\n").unwrap();
    fs::write(ws.path().join("extra.txt"), b"extra\n").unwrap();
    let sq_default = thin_cmd()
        .current_dir(ws.path())
        .args(["squash", "-m", "base plus extra"])
        .output()
        .unwrap();
    assert!(
        sq_default.status.success(),
        "default squash failed: {}",
        String::from_utf8_lossy(&sq_default.stderr)
    );
    assert!(
        String::from_utf8_lossy(&sq_default.stdout).contains("Squashed into"),
        "unexpected plain squash output: {}",
        String::from_utf8_lossy(&sq_default.stdout)
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("base.txt")).unwrap(),
        "base+squashed\n"
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("extra.txt")).unwrap(),
        "extra\n"
    );
    let wc_diff = thin_cmd()
        .current_dir(ws.path())
        .args(["diff", "--name-only"])
        .output()
        .unwrap();
    assert!(wc_diff.status.success());
    assert!(String::from_utf8_lossy(&wc_diff.stdout).trim().is_empty());

    let parent_show = thin_cmd()
        .current_dir(ws.path())
        .args(["query", "show", "@-"])
        .output()
        .unwrap();
    assert!(parent_show.status.success());
    let parent_show_str = String::from_utf8_lossy(&parent_show.stdout);
    assert!(parent_show_str.contains("base plus extra"));
    assert!(parent_show_str.contains("extra.txt"));

    // 2. Path-filtered `squash` moves only selected path into `@-`.
    fs::write(ws.path().join("move.txt"), b"moved\n").unwrap();
    fs::write(ws.path().join("stay.txt"), b"stayed\n").unwrap();
    let sq_path = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "squash", "move.txt"]),
    );
    assert!(
        sq_path["output"]
            .as_str()
            .unwrap()
            .contains("Squashed into")
    );
    let wc_diff_after = thin_cmd()
        .current_dir(ws.path())
        .args(["diff", "--name-only"])
        .output()
        .unwrap();
    let wc_diff_str = String::from_utf8_lossy(&wc_diff_after.stdout);
    assert!(wc_diff_str.contains("stay.txt"));
    assert!(!wc_diff_str.contains("move.txt"));

    let parent_diff = thin_cmd()
        .current_dir(ws.path())
        .args(["diff", "-r", "@-", "--name-only"])
        .output()
        .unwrap();
    let parent_diff_str = String::from_utf8_lossy(&parent_diff.stdout);
    assert!(parent_diff_str.contains("move.txt"));
    assert!(!parent_diff_str.contains("stay.txt"));

    // Finalize `stay.txt` so `@` is fresh for `--keep-emptied`.
    let base2 =
        run_json(
            thin_cmd()
                .current_dir(ws.path())
                .args(["--json", "commit", "-m", "stay commit"]),
        );
    let base2_id = base2["commit"].as_str().unwrap().to_string();
    assert_ne!(base2_id, c1_id);

    // 3. `--keep-emptied` (`-k`) preserves `@`'s change ID instead of abandoning it.
    fs::write(ws.path().join("kept.txt"), b"kept\n").unwrap();
    let desc_before = run_json(thin_cmd().current_dir(ws.path()).args([
        "--json",
        "describe",
        "-m",
        "kept empty source",
    ]));
    let change_id_before = desc_before["wc_change_id"].as_str().unwrap().to_string();
    let sq_keep = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "squash", "-k"]),
    );
    assert_eq!(sq_keep["wc_change_id"], change_id_before);
    let parent_diff2 = thin_cmd()
        .current_dir(ws.path())
        .args(["diff", "-r", "@-", "--name-only"])
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&parent_diff2.stdout).contains("kept.txt"));

    // 4. `squash --from <X>` (without `--into`) must default destination to `@`, NOT `@-`.
    let x_new = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "new", &base2_id, "-m", "branch x"]),
    );
    assert!(!x_new["wc_commit_id"].as_str().unwrap().is_empty());
    fs::write(ws.path().join("from_x.txt"), b"from x\n").unwrap();
    let x_commit = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "commit", "-m", "commit x"]),
    );
    let x_id = x_commit["commit"].as_str().unwrap().to_string();

    // Start `@` on a sibling branch from `base2_id` with its own file `in_wc.txt`.
    run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "new", &base2_id, "-m", "wc dest"]),
    );
    assert!(!ws.path().join("from_x.txt").exists());
    fs::write(ws.path().join("in_wc.txt"), b"in wc\n").unwrap();

    run_json(thin_cmd().current_dir(ws.path()).args([
        "--json",
        "squash",
        "--from",
        &x_id,
        "-m",
        "wc with x",
    ]));
    // `from_x.txt` must be materialized in `@` on disk, and NOT in `@-` (`base2_id`).
    assert_eq!(
        fs::read_to_string(ws.path().join("from_x.txt")).unwrap(),
        "from x\n"
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("in_wc.txt")).unwrap(),
        "in wc\n"
    );
    let wc_diff_x = thin_cmd()
        .current_dir(ws.path())
        .args(["diff", "--name-only"])
        .output()
        .unwrap();
    let wc_diff_x_str = String::from_utf8_lossy(&wc_diff_x.stdout);
    assert!(wc_diff_x_str.contains("from_x.txt"));
    assert!(wc_diff_x_str.contains("in_wc.txt"));
    let parent_diff_x = thin_cmd()
        .current_dir(ws.path())
        .args(["diff", "-r", "@-", "--name-only"])
        .output()
        .unwrap();
    assert!(!String::from_utf8_lossy(&parent_diff_x.stdout).contains("from_x.txt"));

    // 5. `squash --from <S> --into <D>` between two non-`@` commits.
    run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "new", &base2_id]),
    );
    fs::write(ws.path().join("s.txt"), b"source\n").unwrap();
    let s_commit = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "commit", "-m", "source s"]),
    );
    let s_id = s_commit["commit"].as_str().unwrap().to_string();

    run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "new", &base2_id]),
    );
    fs::write(ws.path().join("d.txt"), b"dest\n").unwrap();
    let d_commit = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "commit", "-m", "dest d"]),
    );
    let d_id = d_commit["commit"].as_str().unwrap().to_string();
    let d_change_out = thin_cmd()
        .current_dir(ws.path())
        .args(["log", "-r", &d_id, "--no-graph", "-T", "change_id"])
        .output()
        .unwrap();
    let d_change_id = String::from_utf8_lossy(&d_change_out.stdout)
        .trim()
        .to_string();

    run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "new", &base2_id]),
    );
    run_json(thin_cmd().current_dir(ws.path()).args([
        "--json", "squash", "--from", &s_id, "--into", &d_id, "-m", "s into d",
    ]));
    let d_show = thin_cmd()
        .current_dir(ws.path())
        .args(["query", "show", &d_change_id])
        .output()
        .unwrap();
    assert!(d_show.status.success());
    let d_show_str = String::from_utf8_lossy(&d_show.stdout);
    assert!(d_show_str.contains("s into d"));
    assert!(d_show_str.contains("s.txt"));
    assert!(d_show_str.contains("d.txt"));
}

#[tokio::test]
async fn abandon_command_default_wc_and_explicit_revision() {
    let server = testutils::spawn_server().await;
    let ws = tempfile::tempdir().unwrap();

    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "abandon-proj"])
            .args(["--repo", "abandon-repo"])
            .arg(ws.path()),
    );

    fs::write(ws.path().join("a.txt"), b"v1\n").unwrap();
    let c1 = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "commit", "-m", "c1"]),
    );
    let c1_id = c1["commit"].as_str().unwrap().to_string();

    fs::write(ws.path().join("a.txt"), b"v2\n").unwrap();
    fs::write(ws.path().join("c2.txt"), b"two\n").unwrap();
    let c2 = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "commit", "-m", "c2"]),
    );
    let c2_id = c2["commit"].as_str().unwrap().to_string();

    // 1. Default `abandon` (no args) abandons dirty `@` and materializes clean new `@` on `c2`.
    fs::write(ws.path().join("a.txt"), b"dirty\n").unwrap();
    fs::write(ws.path().join("temp.txt"), b"temp\n").unwrap();
    let ab_wc = thin_cmd()
        .current_dir(ws.path())
        .arg("abandon")
        .output()
        .unwrap();
    assert!(
        ab_wc.status.success(),
        "abandon @ failed: {}",
        String::from_utf8_lossy(&ab_wc.stderr)
    );
    assert!(
        String::from_utf8_lossy(&ab_wc.stdout).contains("Abandoned 1 commits"),
        "unexpected plain abandon output: {}",
        String::from_utf8_lossy(&ab_wc.stdout)
    );
    assert_eq!(fs::read_to_string(ws.path().join("a.txt")).unwrap(), "v2\n");
    assert_eq!(
        fs::read_to_string(ws.path().join("c2.txt")).unwrap(),
        "two\n"
    );
    assert!(!ws.path().join("temp.txt").exists());
    let diff_after_wc = thin_cmd()
        .current_dir(ws.path())
        .args(["diff", "--name-only"])
        .output()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&diff_after_wc.stdout)
            .trim()
            .is_empty()
    );

    // 2. Explicit `abandon <c2_id>` (JSON) rebases `@` onto `c1` and updates disk.
    let ab_c2 = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "abandon", &c2_id]),
    );
    assert!(
        ab_c2["output"]
            .as_str()
            .unwrap()
            .contains("Abandoned 1 commits")
    );
    assert_eq!(fs::read_to_string(ws.path().join("a.txt")).unwrap(), "v1\n");
    assert!(!ws.path().join("c2.txt").exists());
    let parent_log = thin_cmd()
        .current_dir(ws.path())
        .args(["log", "-r", "@-", "--no-graph", "-T", "commit_id"])
        .output()
        .unwrap();
    assert!(parent_log.status.success());
    assert_eq!(String::from_utf8_lossy(&parent_log.stdout).trim(), c1_id);
}

#[tokio::test]
async fn restore_command_reverts_dirty_wc_paths_from_and_to() {
    let server = testutils::spawn_server().await;
    let ws = tempfile::tempdir().unwrap();

    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "restore-proj"])
            .args(["--repo", "restore-repo"])
            .arg(ws.path()),
    );

    fs::write(ws.path().join("a.txt"), b"a-v1\n").unwrap();
    fs::write(ws.path().join("b.txt"), b"b-v1\n").unwrap();
    let c1 = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "commit", "-m", "c1"]),
    );
    let c1_id = c1["commit"].as_str().unwrap().to_string();

    fs::write(ws.path().join("a.txt"), b"a-v2\n").unwrap();
    fs::write(ws.path().join("b.txt"), b"b-v2\n").unwrap();
    run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "commit", "-m", "c2"]),
    );

    // 1. Restore a single dirty path in `@` from `@-` (plain text output).
    fs::write(ws.path().join("a.txt"), b"dirty-a\n").unwrap();
    fs::write(ws.path().join("b.txt"), b"dirty-b\n").unwrap();
    fs::write(ws.path().join("local_only.txt"), b"local\n").unwrap();

    let rest_a = thin_cmd()
        .current_dir(ws.path())
        .args(["restore", "a.txt"])
        .output()
        .unwrap();
    assert!(
        rest_a.status.success(),
        "restore a.txt failed: {}",
        String::from_utf8_lossy(&rest_a.stderr)
    );
    assert!(
        String::from_utf8_lossy(&rest_a.stdout).contains("restored from"),
        "unexpected plain restore output: {}",
        String::from_utf8_lossy(&rest_a.stdout)
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("a.txt")).unwrap(),
        "a-v2\n"
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("b.txt")).unwrap(),
        "dirty-b\n"
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("local_only.txt")).unwrap(),
        "local\n"
    );

    // 2. Restore all remaining dirty edits in `@` from `@-` (JSON).
    let rest_all = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "restore"]),
    );
    assert!(
        rest_all["output"]
            .as_str()
            .unwrap()
            .contains("restored from")
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("b.txt")).unwrap(),
        "b-v2\n"
    );
    assert!(!ws.path().join("local_only.txt").exists());
    let clean_diff = thin_cmd()
        .current_dir(ws.path())
        .args(["diff", "--name-only"])
        .output()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&clean_diff.stdout)
            .trim()
            .is_empty()
    );

    // 3. Restore a locally deleted file on disk.
    fs::remove_file(ws.path().join("a.txt")).unwrap();
    run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "restore", "a.txt"]),
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("a.txt")).unwrap(),
        "a-v2\n"
    );

    // 4. Restore `--from <c1>` into `@` for a specific path.
    run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "restore", "--from", &c1_id, "a.txt"]),
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("a.txt")).unwrap(),
        "a-v1\n"
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("b.txt")).unwrap(),
        "b-v2\n"
    );

    // 5. Restore `--to @-` (without `--from`) defaults `--from` to `@`, copying `@`'s `a.txt` into `@-`.
    fs::write(ws.path().join("a.txt"), b"a-from-wc\n").unwrap();
    run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "restore", "--to", "@-", "a.txt"]),
    );
    let diff_wc_after_to = thin_cmd()
        .current_dir(ws.path())
        .args(["diff", "--name-only"])
        .output()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&diff_wc_after_to.stdout)
            .trim()
            .is_empty(),
        "after restoring @'s a.txt into @-, @ should match @-: {}",
        String::from_utf8_lossy(&diff_wc_after_to.stdout)
    );
    let show_parent = thin_cmd()
        .current_dir(ws.path())
        .args(["query", "show", "@-"])
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&show_parent.stdout).contains("a-from-wc"));

    // 6. Restore `--from <c1> --to @-` on `b.txt` updates `@-` and rebases `@` cleanly.
    run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "restore", "--from", &c1_id, "--to", "@-", "b.txt"]),
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("b.txt")).unwrap(),
        "b-v1\n"
    );
}

#[tokio::test]
async fn bookmark_set_create_fast_forward_and_backwards_guard() {
    let server = testutils::spawn_server().await;
    let ws = tempfile::tempdir().unwrap();

    run_json(
        thin_cmd()
            .arg("--json")
            .arg("open")
            .args(["--server", server.url()])
            .args(["--project", "bm-proj"])
            .args(["--repo", "bm-repo"])
            .arg(ws.path()),
    );

    fs::write(ws.path().join("a.txt"), b"1\n").unwrap();
    let c1 = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "commit", "-m", "c1"]),
    );
    let c1_id = c1["commit"].as_str().unwrap().to_string();

    fs::write(ws.path().join("a.txt"), b"2\n").unwrap();
    let c2 = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "commit", "-m", "c2"]),
    );
    let c2_id = c2["commit"].as_str().unwrap().to_string();

    // 1. Create bookmark (plain text) on c1.
    let bm_create = thin_cmd()
        .current_dir(ws.path())
        .args(["bookmark", "set", "main", "-r", &c1_id])
        .output()
        .unwrap();
    assert!(
        bm_create.status.success(),
        "bookmark set create failed: {}",
        String::from_utf8_lossy(&bm_create.stderr)
    );
    assert!(
        String::from_utf8_lossy(&bm_create.stdout).contains("Moved/created bookmark main"),
        "unexpected plain bookmark output: {}",
        String::from_utf8_lossy(&bm_create.stdout)
    );
    let log_main = thin_cmd()
        .current_dir(ws.path())
        .args(["log", "-r", "main", "--no-graph", "-T", "commit_id"])
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&log_main.stdout).trim(), c1_id);

    // 2. Fast-forward bookmark (JSON) to c2.
    let bm_ff = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "bookmark", "set", "main", "-r", &c2_id]),
    );
    assert!(bm_ff["output"].as_str().unwrap().contains("bookmark main"));
    let log_main2 = thin_cmd()
        .current_dir(ws.path())
        .args(["log", "-r", "main", "--no-graph", "-T", "commit_id"])
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&log_main2.stdout).trim(), c2_id);

    // 3. Default `-r @` points new bookmark `tip` at current `@`.
    let bm_tip = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "bookmark", "set", "tip"]),
    );
    let wc_id = bm_tip["wc_commit_id"].as_str().unwrap().to_string();
    let log_tip = thin_cmd()
        .current_dir(ws.path())
        .args(["log", "-r", "tip", "--no-graph", "-T", "commit_id"])
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&log_tip.stdout).trim(), wc_id);

    // 4. Backwards move without `-B` fails and leaves `main` at c2.
    let bm_back_fail = thin_cmd()
        .current_dir(ws.path())
        .args(["bookmark", "set", "main", "-r", &c1_id])
        .output()
        .unwrap();
    assert!(!bm_back_fail.status.success());
    let stderr = String::from_utf8_lossy(&bm_back_fail.stderr);
    assert!(
        stderr.contains("backwards or sideways"),
        "expected backwards/sideways refusal, got: {stderr}"
    );
    let log_still_c2 = thin_cmd()
        .current_dir(ws.path())
        .args(["log", "-r", "main", "--no-graph", "-T", "commit_id"])
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&log_still_c2.stdout).trim(), c2_id);

    // 5. Backwards move with `-B` succeeds.
    run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "bookmark", "set", "main", "-r", &c1_id, "-B"]),
    );
    let log_back_ok = thin_cmd()
        .current_dir(ws.path())
        .args(["log", "-r", "main", "--no-graph", "-T", "commit_id"])
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&log_back_ok.stdout).trim(), c1_id);

    // 6. Sideways move without `--allow-backwards` fails; with `--allow-backwards` succeeds.
    run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "new", &c1_id]),
    );
    fs::write(ws.path().join("side.txt"), b"side\n").unwrap();
    let c3 = run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "commit", "-m", "c3"]),
    );
    let c3_id = c3["commit"].as_str().unwrap().to_string();

    run_json(
        thin_cmd()
            .current_dir(ws.path())
            .args(["--json", "bookmark", "set", "main", "-r", &c2_id]),
    );
    let bm_side_fail = thin_cmd()
        .current_dir(ws.path())
        .args(["bookmark", "set", "main", "-r", &c3_id])
        .output()
        .unwrap();
    assert!(!bm_side_fail.status.success());

    run_json(thin_cmd().current_dir(ws.path()).args([
        "--json",
        "bookmark",
        "set",
        "main",
        "-r",
        &c3_id,
        "--allow-backwards",
    ]));
    let log_side_ok = thin_cmd()
        .current_dir(ws.path())
        .args(["log", "-r", "main", "--no-graph", "-T", "commit_id"])
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&log_side_ok.stdout).trim(), c3_id);
}
