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

//! Tests for `scripts/check-git-import.sh`, the import check run after `jj server import-git`.
//!
//! Each scenario imports a small fixture repository into a SQLite server and runs the script
//! against the original fixture: a correct import checked in full and through `--ref`, one
//! changed byte (in a root or a later commit), a branch at the wrong commit, a missing commit, an
//! extra branch, a missing blob, a failed export, a failing helper, and bad arguments. The
//! mismatch tests also check that the script names the oldest commits that differ, also for refs
//! that have no exported counterpart.

#![cfg(unix)]

use std::ffi::{OsStr, OsString};
use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const GIT_ENV: &[(&str, &str)] = &[
    // The developer's config must not reach the fixture, for example `commit.gpgsign`.
    ("GIT_CONFIG_GLOBAL", "/dev/null"),
    ("GIT_CONFIG_NOSYSTEM", "1"),
    ("GIT_AUTHOR_NAME", "Git Author"),
    ("GIT_AUTHOR_EMAIL", "author@example.com"),
    ("GIT_AUTHOR_DATE", "1730000000 +0000"),
    ("GIT_COMMITTER_NAME", "Git Committer"),
    ("GIT_COMMITTER_EMAIL", "committer@example.com"),
    ("GIT_COMMITTER_DATE", "1730000000 +0000"),
];

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .args(args)
        .envs(GIT_ENV.iter().copied())
        .output()
        .expect("git CLI should execute");
    assert!(
        out.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_string()
}

/// Builds `c1 -> c2 -> c3` on `main`, `f1` on `feature` from `c1`, a merge into `main`, then a
/// commit adding a submodule entry `sub` and an empty commit on `main`. Tag `v1` (annotated)
/// points at the submodule commit; tag `off` at `off`, a child of `f1` on no branch; and
/// `origin/topic` at `r1`, a child of `main` that only that remote-tracking branch reaches.
/// `a_txt` is the content the root commit `c1` adds and `b_txt` the content `c2` adds, so two
/// fixtures can differ in exactly one file of one commit.
fn make_fixture(dir: &Path, a_txt: &str, b_txt: &str) {
    fs::create_dir_all(dir).unwrap();
    git(dir, &["init", "-b", "main"]);
    fs::write(dir.join("a.txt"), a_txt).unwrap();
    fs::write(dir.join("run.sh"), "#!/bin/sh\necho hi\n").unwrap();
    fs::set_permissions(dir.join("run.sh"), fs::Permissions::from_mode(0o755)).unwrap();
    std::os::unix::fs::symlink("a.txt", dir.join("link")).unwrap();
    git(dir, &["add", "."]);
    git(dir, &["commit", "-m", "c1"]);
    fs::write(dir.join("b.txt"), b_txt).unwrap();
    git(dir, &["add", "."]);
    git(dir, &["commit", "-m", "c2"]);
    fs::write(dir.join("a.txt"), "two\n").unwrap();
    git(dir, &["commit", "-am", "c3"]);
    git(dir, &["checkout", "-b", "feature", "HEAD~2"]);
    fs::write(dir.join("f.txt"), "f\n").unwrap();
    git(dir, &["add", "."]);
    git(dir, &["commit", "-m", "f1"]);
    git(dir, &["checkout", "main"]);
    git(dir, &["merge", "--no-ff", "feature", "-m", "merge"]);
    let c1 = git(dir, &["rev-list", "--max-parents=0", "main"]);
    let gitlink = format!("160000,{c1},sub");
    git(dir, &["update-index", "--add", "--cacheinfo", &gitlink]);
    git(dir, &["commit", "-m", "sub"]);
    git(dir, &["tag", "-a", "v1", "-m", "v1"]);
    git(dir, &["commit", "--allow-empty", "-m", "empty"]);

    git(dir, &["checkout", "--detach", "feature"]);
    fs::write(dir.join("off.txt"), "off\n").unwrap();
    git(dir, &["add", "off.txt"]);
    git(dir, &["commit", "-m", "off"]);
    git(dir, &["tag", "off"]);
    git(dir, &["checkout", "--detach", "main"]);
    fs::write(dir.join("r.txt"), "r\n").unwrap();
    git(dir, &["add", "r.txt"]);
    git(dir, &["commit", "-m", "r1"]);
    git(dir, &["update-ref", "refs/remotes/origin/topic", "HEAD"]);
    git(dir, &["checkout", "main"]);
}

/// The message of a check that passes on the full fixture.
const FULL_FIXTURE_OK: &str =
    "OK: 2 branches, 2 tags, 1 remote branch and HEAD match the Git source (9 commits).";

struct Env {
    dir: tempfile::TempDir,
    server: testutils::ServerGuard,
}

impl Env {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("xdg")).unwrap();
        fs::create_dir_all(dir.path().join("tmp")).unwrap();
        let server = testutils::spawn_sqlite_server(&dir.path().join("check.db")).await;
        Self { dir, server }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// Sets the environment both jj and the script need: no daemon, an isolated config, and a
    /// private TMPDIR so the test can check that the script removes its temporary export.
    fn isolate(&self, cmd: &mut Command) {
        for var in testutils::SANITIZED_DAEMON_ENV_VARS {
            cmd.env_remove(var);
        }
        cmd.env_remove("JJ_SERVER_DAEMON_SOCKET_DIR")
            .env("XDG_CONFIG_HOME", self.path("xdg"))
            .env("JJ_SERVER_DAEMON_CONFIG", self.path("xdg/daemon.toml"))
            .env("JJ_SERVER_USE_DAEMON", "0")
            .env("JJ_USER", "Server Developer")
            .env("JJ_EMAIL", "dev@example.com")
            .env("TMPDIR", self.path("tmp"));
    }

    fn import(&self, repo_id: &str, source: &Path) {
        let mut cmd = Command::new(assert_cmd::cargo::cargo_bin!("jj"));
        self.isolate(&mut cmd);
        let out = cmd
            .current_dir(self.dir.path())
            .args(["server", "import-git", "--server", self.server.url()])
            .args(["--project-id", "proj", "--repo-id", repo_id, "--create"])
            .arg("--git-dir")
            .arg(source)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "import-git failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn check(&self, repo_id: &str, source: &Path, refs: &[&str]) -> Output {
        self.check_with(repo_id, source, refs, |_| {})
    }

    /// Runs the check; `setup` can replace the `--jj` binary or the environment.
    fn check_with(
        &self,
        repo_id: &str,
        source: &Path,
        refs: &[&str],
        setup: impl FnOnce(&mut Command),
    ) -> Output {
        let mut args: Vec<&OsStr> = vec![
            "--server".as_ref(),
            self.server.url().as_ref(),
            "--repo-id".as_ref(),
            repo_id.as_ref(),
            "--source".as_ref(),
            source.as_os_str(),
        ];
        for r in refs {
            args.extend::<[&OsStr; 2]>(["--ref".as_ref(), r.as_ref()]);
        }
        self.run_script_with(&args, setup)
    }

    fn run_script(&self, args: &[&OsStr]) -> Output {
        self.run_script_with(args, |_| {})
    }

    fn run_script_with(&self, args: &[&OsStr], setup: impl FnOnce(&mut Command)) -> Output {
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../scripts/check-git-import.sh");
        let mut cmd = Command::new("bash");
        self.isolate(&mut cmd);
        cmd.arg(script)
            .arg("--jj")
            .arg(assert_cmd::cargo::cargo_bin!("jj"))
            .args(args);
        setup(&mut cmd);
        let out = cmd.output().unwrap();
        let leftover: Vec<_> = fs::read_dir(self.path("tmp")).unwrap().collect();
        assert!(
            leftover.is_empty(),
            "script left temporary files: {leftover:?}"
        );
        out
    }

    /// Writes an executable shell script `name` with `body` and returns its path.
    fn write_script(&self, name: &str, body: &str) -> PathBuf {
        let path = self.path(name);
        fs::write(&path, format!("#!/bin/sh\n{body}")).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        path
    }
}

/// A copy of `source` with every ref, so the copy can be changed before it is imported.
fn mirror(env: &Env, source: &Path, name: &str) -> PathBuf {
    git(
        env.dir.path(),
        &["clone", "--mirror", source.to_str().unwrap(), name],
    );
    env.path(name)
}

fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

#[tokio::test]
async fn test_check_git_import_passes_on_a_correct_import() {
    let env = Env::new().await;
    let source = env.path("source");
    make_fixture(&source, "one\n", "hello\n");
    env.import("repo-ok", &source);

    let out = env.check("repo-ok", &source, &[]);

    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
    assert!(stdout(&out).contains(FULL_FIXTURE_OK), "{}", stdout(&out));
}

#[tokio::test]
async fn test_check_git_import_checks_only_the_given_refs() {
    let env = Env::new().await;
    let source = env.path("source");
    make_fixture(&source, "one\n", "hello\n");
    env.import("repo-ok", &source);

    // `feature` and the commits only tags and remote-tracking branches reach are in the export,
    // but outside each of these checks.
    for (r, ok) in [
        (
            "main",
            "OK: branch main matches the Git source (7 commits).",
        ),
        ("v1", "OK: tag v1 matches the Git source (6 commits)."),
        ("off", "OK: tag off matches the Git source (3 commits)."),
        (
            "origin/topic",
            "OK: remote branch origin/topic matches the Git source (8 commits).",
        ),
        (
            "main~3",
            "OK: revision main~3 matches the Git source (3 commits).",
        ),
    ] {
        let out = env.check("repo-ok", &source, &[r]);
        assert_eq!(out.status.code(), Some(0), "--ref {r}: {}", stderr(&out));
        assert!(stdout(&out).contains(ok), "--ref {r}: {}", stdout(&out));
    }

    let out = env.check("repo-ok", &source, &["feature", "off"]);
    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
    assert!(
        stdout(&out).contains("OK: branch feature and tag off match the Git source (3 commits)."),
        "{}",
        stdout(&out)
    );
}

#[tokio::test]
async fn test_check_git_import_fails_on_a_changed_byte() {
    let env = Env::new().await;
    let source = env.path("source");
    let altered = env.path("altered");
    make_fixture(&source, "one\n", "hello\n");
    make_fixture(&altered, "one\n", "hellp\n");
    env.import("repo-altered", &altered);

    let out = env.check("repo-altered", &source, &[]);

    assert_eq!(out.status.code(), Some(1), "stderr: {}", stderr(&out));
    let err = stderr(&out);
    assert!(
        err.contains("FAIL: the import does not match the Git source."),
        "{err}"
    );
    let main = git(&source, &["rev-parse", "main"]);
    let exported_main = git(&altered, &["rev-parse", "main"]);
    assert!(
        err.contains(&format!(
            "branch main is at {main} in the source but {exported_main} in the export"
        )),
        "{err}"
    );
    let r1 = git(&source, &["rev-parse", "origin/topic"]);
    assert!(
        err.contains(&format!(
            "remote branch origin/topic is at {r1} in the source, which is missing from the export"
        )),
        "{err}"
    );
    // `feature` and `off` do not contain the changed commit.
    assert!(!err.contains("feature"), "{err}");
    assert!(!err.contains("tag off"), "{err}");
}

#[tokio::test]
async fn test_check_git_import_fails_on_a_branch_at_another_commit_of_the_history() {
    let env = Env::new().await;
    let source = env.path("source");
    make_fixture(&source, "one\n", "hello\n");
    // `feature` moves to `c2` on `main`, while the merge on `main` still reaches its real tip
    // `f1`, so both repositories have the same commits.
    let moved = mirror(&env, &source, "moved");
    git(&moved, &["update-ref", "refs/heads/feature", "main~4"]);
    env.import("repo-moved", &moved);

    let out = env.check("repo-moved", &source, &[]);

    assert_eq!(out.status.code(), Some(1), "stderr: {}", stderr(&out));
    let f1 = git(&source, &["rev-parse", "feature"]);
    let c2 = git(&source, &["rev-parse", "main~4"]);
    let err = stderr(&out);
    assert!(
        err.contains(&format!(
            "branch feature is at {f1} in the source but {c2} in the export"
        )),
        "{err}"
    );
    assert!(!err.contains("branch main"), "{err}");
}

#[tokio::test]
async fn test_check_git_import_fails_on_an_extra_branch_unless_refs_are_given() {
    let env = Env::new().await;
    let source = env.path("source");
    make_fixture(&source, "one\n", "hello\n");
    let extended = mirror(&env, &source, "extended");
    let extra = git(
        &extended,
        &["commit-tree", "main^{tree}", "-p", "main", "-m", "extra"],
    );
    git(&extended, &["update-ref", "refs/heads/extra", &extra]);
    env.import("repo-extended", &extended);

    let out = env.check("repo-extended", &source, &[]);
    assert_eq!(out.status.code(), Some(1), "stderr: {}", stderr(&out));
    let err = stderr(&out);
    assert!(
        err.contains(&format!(
            "branch extra is in the export at {extra} but not in the source"
        )),
        "{err}"
    );

    let out = env.check("repo-extended", &source, &["main", "feature"]);
    assert_eq!(out.status.code(), Some(0), "stderr: {}", stderr(&out));
}

#[tokio::test]
async fn test_check_git_import_fails_on_a_missing_blob() {
    let env = Env::new().await;
    let source = env.path("source");
    make_fixture(&source, "one\n", "hello\n");
    env.import("repo-ok", &source);
    // A jj wrapper that drops the blob of `b.txt` from the export, as an exporter that failed
    // to write one file would. Every commit is still there.
    let blob = git(&source, &["rev-parse", "main:b.txt"]);
    let jj = assert_cmd::cargo::cargo_bin!("jj");
    let wrapper = env.write_script(
        "jj-drop-blob",
        &format!(
            r#"for arg; do
  if [ "$prev" = --git-dir ]; then git_dir="$arg"; fi
  prev="$arg"
done
"{jj}" "$@" || exit
rm "$git_dir/objects/{dir}/{file}"
"#,
            jj = jj.display(),
            dir = &blob[..2],
            file = &blob[2..],
        ),
    );

    let out = env.check_with("repo-ok", &source, &[], |cmd| {
        cmd.arg("--jj").arg(&wrapper);
    });

    assert_eq!(out.status.code(), Some(1), "stderr: {}", stderr(&out));
    let err = stderr(&out);
    assert!(
        err.contains("objects reachable from the source refs are missing from the export:"),
        "{err}"
    );
    assert!(err.contains(&blob), "{err}");
}

#[tokio::test]
async fn test_check_git_import_names_the_commit_and_path_of_a_changed_byte() {
    let env = Env::new().await;
    let source = env.path("source");
    let altered = env.path("altered");
    make_fixture(&source, "one\n", "hello\n");
    make_fixture(&altered, "one\n", "hellp\n");
    env.import("repo-altered", &altered);

    let out = env.check("repo-altered", &source, &[]);

    assert_eq!(out.status.code(), Some(1), "stderr: {}", stderr(&out));
    let c2 = git(&source, &["rev-parse", "main~4"]);
    let exported_c2 = git(&altered, &["rev-parse", "main~4"]);
    let err = stderr(&out);
    assert!(
        err.contains(&format!(
            "commit {c2} (c2) differs: exported as {exported_c2}"
        )),
        "{err}"
    );
    assert!(err.contains("M\tb.txt"), "{err}");
    // c3, merge, sub, empty and r1.
    assert!(
        err.contains("5 more source commits differ only through an ancestor."),
        "{err}"
    );
}

#[tokio::test]
async fn test_check_git_import_names_a_changed_byte_in_a_root_commit() {
    let env = Env::new().await;
    let source = env.path("source");
    let altered = env.path("altered");
    make_fixture(&source, "one\n", "hello\n");
    make_fixture(&altered, "onf\n", "hello\n");
    env.import("repo-root", &altered);

    let out = env.check("repo-root", &source, &[]);

    assert_eq!(out.status.code(), Some(1), "stderr: {}", stderr(&out));
    let c1 = git(&source, &["rev-list", "--max-parents=0", "main"]);
    let err = stderr(&out);
    assert!(err.contains(&format!("commit {c1} (c1) differs")), "{err}");
    assert!(err.contains("M\ta.txt"), "{err}");
    assert!(!err.contains("missing commit"), "{err}");
}

#[tokio::test]
async fn test_check_git_import_names_a_missing_commit() {
    let env = Env::new().await;
    let source = env.path("source");
    let short = env.path("short");
    make_fixture(&source, "one\n", "hello\n");
    // A bare clone has no remote-tracking branches; without `v1` and with `main` at `c3`,
    // nothing reaches the merge or its descendants.
    git(
        env.dir.path(),
        &["clone", "--bare", source.to_str().unwrap(), "short"],
    );
    git(&short, &["tag", "-d", "v1"]);
    git(&short, &["update-ref", "refs/heads/main", "main~3"]);
    env.import("repo-short", &short);

    let out = env.check("repo-short", &source, &[]);

    assert_eq!(out.status.code(), Some(1), "stderr: {}", stderr(&out));
    let merge = git(&source, &["rev-parse", "main~2"]);
    let err = stderr(&out);
    assert!(
        err.contains(&format!("missing commit {merge} (merge)")),
        "{err}"
    );
    assert!(
        err.contains("3 more source commits differ only through an ancestor."),
        "{err}"
    );
}

#[tokio::test]
async fn test_check_git_import_names_an_exported_commit_outside_the_source_refs() {
    let env = Env::new().await;
    let source = env.path("source");
    make_fixture(&source, "one\n", "hello\n");
    let extended = mirror(&env, &source, "extended");
    let extra = git(
        &extended,
        &["commit-tree", "main^{tree}", "-p", "main", "-m", "extra"],
    );
    git(&extended, &["update-ref", "refs/heads/extra", &extra]);
    env.import("repo-extended", &extended);

    let out = env.check("repo-extended", &source, &[]);

    assert_eq!(out.status.code(), Some(1), "stderr: {}", stderr(&out));
    let err = stderr(&out);
    assert!(
        err.contains(&format!(
            "unexpected exported commit {extra} (extra), not reachable from the source refs"
        )),
        "{err}"
    );
}

#[tokio::test]
async fn test_check_git_import_explains_only_the_given_refs() {
    let env = Env::new().await;
    let source = env.path("source");
    let altered = env.path("altered");
    make_fixture(&source, "one\n", "hello\n");
    make_fixture(&altered, "one\n", "hellp\n");
    // `extra` grows from `f1`, which both sides share, so it is the oldest commit of its branch
    // that the source lacks.
    let extra = git(
        &altered,
        &["commit-tree", "main^{tree}", "-p", "feature", "-m", "extra"],
    );
    git(&altered, &["update-ref", "refs/heads/extra", &extra]);
    env.import("repo-altered", &altered);

    let out = env.check("repo-altered", &source, &["main"]);

    assert_eq!(out.status.code(), Some(1), "stderr: {}", stderr(&out));
    let c2 = git(&source, &["rev-parse", "main~4"]);
    let err = stderr(&out);
    assert!(err.contains(&format!("commit {c2} (c2) differs")), "{err}");
    // c3, merge, sub and empty; r1 and `extra` are outside `main`.
    assert!(
        err.contains("4 more source commits differ only through an ancestor."),
        "{err}"
    );
    assert!(!err.contains("unexpected"), "{err}");
}

#[tokio::test]
async fn test_check_git_import_explains_a_ref_with_no_exported_counterpart() {
    let env = Env::new().await;
    let source = env.path("source");
    let altered = env.path("altered");
    make_fixture(&source, "one\n", "hello\n");
    make_fixture(&altered, "one\n", "hellp\n");
    env.import("repo-altered", &altered);

    let c1 = git(&source, &["rev-list", "--max-parents=0", "main"]);
    let c2 = git(&source, &["rev-parse", "main~4"]);
    let exported_c2 = git(&altered, &["rev-parse", "main~4"]);
    // The export has no refs for tags, remote-tracking branches or revisions, and the commits
    // these refs point at changed with `c2`, so none of them has an exported counterpart. Their
    // histories still share `c1` and `f1` with the export.
    for (r, descendants) in [
        // c3, merge and sub.
        ("v1", 3),
        // c3, merge, sub, empty and r1.
        ("origin/topic", 5),
        ("main~1", 3),
    ] {
        let out = env.check("repo-altered", &source, &[r]);
        assert_eq!(out.status.code(), Some(1), "--ref {r}: {}", stderr(&out));
        let err = stderr(&out);
        assert!(
            err.contains(&format!(
                "commit {c2} (c2) differs: exported as {exported_c2}"
            )),
            "--ref {r}: {err}"
        );
        assert!(err.contains("M\tb.txt"), "--ref {r}: {err}");
        assert!(
            err.contains(&format!(
                "{descendants} more source commits differ only through an ancestor."
            )),
            "--ref {r}: {err}"
        );
        assert!(!err.contains("missing commit"), "--ref {r}: {err}");
        assert!(!err.contains(&c1), "--ref {r}: {err}");
    }
}

#[tokio::test]
async fn test_check_git_import_explains_a_branch_missing_from_the_export() {
    let env = Env::new().await;
    let source = env.path("source");
    make_fixture(&source, "one\n", "hello\n");
    // Without its branch, every commit of `feature` is still in the export through the merge on
    // `main`, so only the branch itself is missing.
    let pruned = mirror(&env, &source, "pruned");
    git(&pruned, &["update-ref", "-d", "refs/heads/feature"]);
    env.import("repo-pruned", &pruned);

    let out = env.check("repo-pruned", &source, &["feature"]);

    assert_eq!(out.status.code(), Some(1), "stderr: {}", stderr(&out));
    let f1 = git(&source, &["rev-parse", "feature"]);
    let err = stderr(&out);
    assert!(
        err.contains(&format!(
            "branch feature is at {f1} in the source but missing in the export"
        )),
        "{err}"
    );
    assert!(!err.contains("missing commit"), "{err}");
    assert!(!err.contains("differ only through an ancestor"), "{err}");
}

#[tokio::test]
async fn test_check_git_import_names_a_changed_commit_that_only_a_tag_reaches() {
    let env = Env::new().await;
    let source = env.path("source");
    make_fixture(&source, "one\n", "hello\n");
    // `off` again, with the same parents, author, committer and subject but without `off.txt`.
    // No exported branch reaches either version.
    let retagged = mirror(&env, &source, "retagged");
    let exported_off = git(
        &retagged,
        &[
            "commit-tree",
            "feature^{tree}",
            "-p",
            "feature",
            "-m",
            "off",
        ],
    );
    git(&retagged, &["tag", "-f", "off", &exported_off]);
    env.import("repo-retagged", &retagged);

    let out = env.check("repo-retagged", &source, &[]);

    assert_eq!(out.status.code(), Some(1), "stderr: {}", stderr(&out));
    let off = git(&source, &["rev-parse", "off"]);
    let err = stderr(&out);
    assert!(
        err.contains(&format!(
            "commit {off} (off) differs: exported as {exported_off}"
        )),
        "{err}"
    );
    assert!(err.contains("D\toff.txt"), "{err}");
    assert!(!err.contains("missing commit"), "{err}");
    assert!(!err.contains("unexpected"), "{err}");
}

#[tokio::test]
async fn test_check_git_import_rejects_a_source_that_is_not_a_git_repository() {
    let env = Env::new().await;

    let out = env.check("repo-ok", &env.path("nope"), &[]);

    assert_eq!(out.status.code(), Some(2), "stderr: {}", stderr(&out));
    assert!(stderr(&out).contains("--source is not a usable Git repository"));
}

#[tokio::test]
async fn test_check_git_import_fails_when_the_export_fails() {
    let env = Env::new().await;
    let source = env.path("source");
    make_fixture(&source, "one\n", "hello\n");

    // Nothing was imported as repo-missing, so the server rejects the export. The check on the
    // server's NotFound shows that the export ran and that the script relays its error; a jj
    // that does not know the subcommand fails before it reaches the server.
    let out = env.check("repo-missing", &source, &[]);

    let err = stderr(&out);
    assert_eq!(out.status.code(), Some(1), "stderr: {err}");
    assert!(err.contains("FAIL: jj server export-git failed:"), "{err}");
    assert!(err.contains("status: NotFound"), "{err}");
    assert!(err.contains("repo-missing"), "{err}");
}

#[tokio::test]
async fn test_check_git_import_exits_1_when_a_helper_fails() {
    let env = Env::new().await;
    let source = env.path("source");
    make_fixture(&source, "one\n", "hello\n");
    env.import("repo-ok", &source);
    // `sort` exits 2 on errors such as a full TMPDIR, which must not read as bad usage.
    fs::create_dir_all(env.path("bin")).unwrap();
    env.write_script("bin/sort", "exit 2\n");
    let mut path = OsString::from(env.path("bin"));
    path.push(":");
    path.push(std::env::var_os("PATH").unwrap_or_default());

    let out = env.check_with("repo-ok", &source, &[], |cmd| {
        cmd.env("PATH", &path);
    });

    assert_eq!(out.status.code(), Some(1), "stderr: {}", stderr(&out));
}

#[tokio::test]
async fn test_check_git_import_rejects_missing_arguments_and_bad_refs() {
    let env = Env::new().await;
    let source = env.path("source");
    make_fixture(&source, "one\n", "hello\n");

    let no_repo_id = env.run_script(&[
        "--server".as_ref(),
        env.server.url().as_ref(),
        "--source".as_ref(),
        source.as_os_str(),
    ]);
    assert_eq!(no_repo_id.status.code(), Some(2));
    assert!(stderr(&no_repo_id).contains("--repo-id is required"));

    let bad_ref = env.check("repo-ok", &source, &["no-such-branch"]);
    assert_eq!(bad_ref.status.code(), Some(2));
    assert!(stderr(&bad_ref).contains("--ref no-such-branch is not a commit"));

    let option_ref = env.check("repo-ok", &source, &["--branches"]);
    assert_eq!(option_ref.status.code(), Some(2));
    assert!(stderr(&option_ref).contains("--ref takes a branch, tag or revision, not an option"));
}
