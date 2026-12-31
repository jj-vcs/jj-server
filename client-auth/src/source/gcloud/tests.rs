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

//! The fake-gcloud suite: a shell script at a configured absolute path stands in for gcloud.

use std::os::unix::fs::PermissionsExt as _;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use super::*;
use crate::jwt::make_test_jwt;

pub(crate) const ACCOUNT: &str = "alice@example.com";

/// The text real gcloud prints for an account with no valid credentials.
pub(crate) const NOT_LOGGED_IN_STDERR: &str = "ERROR: (gcloud.auth.print-identity-token) Your \
current active account [alice@example.com] does not have any valid credentials\nPlease run:\n\n  \
$ gcloud auth login\n\nto obtain new credentials.\n";

pub(crate) fn token_for(email: &str, lifetime_secs: u64) -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    make_test_jwt(&serde_json::json!({
        "iss": "https://accounts.google.com",
        "aud": "32555940559.apps.googleusercontent.com",
        "azp": "32555940559.apps.googleusercontent.com",
        "email": email,
        "email_verified": true,
        "hd": "example.com",
        "iat": now,
        "exp": now + lifetime_secs,
    }))
}

/// A directory holding an executable fake `gcloud` with `body` after `#!/bin/sh`. The body can
/// use `$DIR` for the directory.
pub(crate) struct FakeGcloud {
    pub(crate) dir: tempfile::TempDir,
}

impl FakeGcloud {
    pub(crate) fn new(body: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let script = format!("#!/bin/sh\nDIR='{}'\n{body}\n", dir.path().display());
        let path = dir.path().join("gcloud");
        std::fs::write(&path, script).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        Self { dir }
    }

    /// Prints the token stored with [`FakeGcloud::set_token`] and counts invocations.
    pub(crate) fn printing_token(token: &str) -> Self {
        let fake = Self::new("echo run >> \"$DIR/count\"\ncat \"$DIR/token\"");
        fake.set_token(token);
        fake
    }

    pub(crate) fn set_token(&self, token: &str) {
        std::fs::write(self.dir.path().join("token"), format!("{token}\n")).unwrap();
    }

    pub(crate) fn path(&self) -> PathBuf {
        self.dir.path().join("gcloud")
    }

    pub(crate) fn runs(&self) -> usize {
        std::fs::read_to_string(self.dir.path().join("count"))
            .map(|s| s.lines().count())
            .unwrap_or(0)
    }

    pub(crate) fn read(&self, name: &str) -> String {
        std::fs::read_to_string(self.dir.path().join(name)).unwrap_or_default()
    }

    pub(crate) fn source(&self) -> GcloudSource {
        GcloudSource::new(Some(self.path()), ACCOUNT.to_string())
    }
}

fn pid_alive(pid: i32) -> bool {
    rustix::process::Pid::from_raw(pid)
        .is_some_and(|pid| rustix::process::test_kill_process(pid).is_ok())
}

fn assert_dies(pid_file: &str) {
    let pid: i32 = pid_file.trim().parse().expect("background pid");
    let deadline = Instant::now() + Duration::from_secs(5);
    while pid_alive(pid) {
        assert!(Instant::now() < deadline, "helper {pid} outlived the fetch");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn runs_the_fixed_argv_in_root_with_prompts_disabled() {
    let fake = FakeGcloud::new(
        "printf '%s\\n' \"$@\" > \"$DIR/argv\"\npwd > \"$DIR/cwd\"\n\
         echo \"$CLOUDSDK_CORE_DISABLE_PROMPTS\" > \"$DIR/prompts\"\n\
         readlink /proc/self/fd/0 > \"$DIR/stdin\" 2>/dev/null\ncat \"$DIR/token\"",
    );
    fake.set_token(&token_for(ACCOUNT, 3600));
    let tok = fake.source().fetch().unwrap();
    assert_eq!(tok.email.as_deref(), Some(ACCOUNT));
    assert_eq!(
        fake.read("argv"),
        "auth\nprint-identity-token\n--account\nalice@example.com\n"
    );
    assert_eq!(fake.read("cwd"), "/\n");
    assert_eq!(fake.read("prompts"), "1\n");
    if std::path::Path::new("/proc/self/fd/0").exists() {
        assert_eq!(fake.read("stdin"), "/dev/null\n");
    }
}

#[test]
fn gcloud_does_not_inherit_client_credentials() {
    let names = [
        "JJ_SERVER_CLIENT_AUTH_TOKEN",
        "JJ_SERVER_CLIENT_AUTH_TOKEN_FILE",
        "JJ_SERVER_CLIENT_AUTH_ORIGINS",
        "JJ_SERVER_COMMIT_TOKEN",
        "HOME",
    ];
    let cmd = command(
        Path::new("/x/gcloud"),
        &[],
        names.iter().map(std::ffi::OsString::from),
    );
    let removed: Vec<_> = cmd
        .get_envs()
        .filter(|(_, v)| v.is_none())
        .map(|(k, _)| k.to_string_lossy().into_owned())
        .collect();
    assert_eq!(removed.len(), 4, "{removed:?}");
    assert!(!removed.iter().any(|k| k == "HOME"));
}

#[test]
fn not_logged_in_reports_the_error_line_and_the_login_command() {
    let fake = FakeGcloud::new(&format!(
        "printf '%s' '{}' >&2\nexit 1",
        NOT_LOGGED_IN_STDERR.replace('\'', "'\\''")
    ));
    let err = fake.source().fetch().unwrap_err();
    assert_eq!(err.kind(), LocalFailure::TokenUnavailable);
    assert_eq!(
        err.message(),
        "Could not get a Google identity token for alice@example.com: ERROR: \
         (gcloud.auth.print-identity-token) Your current active account [alice@example.com] \
         does not have any valid credentials. Run `gcloud auth login alice@example.com`."
    );
}

#[test]
fn a_failure_without_an_error_line_reports_the_exit_status() {
    let fake = FakeGcloud::new("echo noise >&2\nexit 3");
    let err = fake.source().fetch().unwrap_err();
    assert!(
        err.message().contains("gcloud exited with status 3"),
        "{err}"
    );
}

/// A token for another account, or a service account's token with no email, is refused.
#[test]
fn a_token_for_another_account_is_refused() {
    let fake = FakeGcloud::printing_token(&token_for("bob@example.com", 3600));
    let err = fake.source().fetch().unwrap_err();
    assert!(
        err.message().contains("bob@example.com") && err.message().contains(ACCOUNT),
        "{err}"
    );
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    // The claim is unverified: control characters in it never reach the message.
    fake.set_token(&token_for("bob\u{1b}[2J@example.com", 3600));
    let err = fake.source().fetch().unwrap_err();
    assert!(!err.message().contains('\u{1b}'), "{err:?}");
    assert!(err.message().contains("bob[2J@example.com"), "{err}");
    fake.set_token(&make_test_jwt(&serde_json::json!({"exp": now + 3600})));
    let err = fake.source().fetch().unwrap_err();
    assert!(err.message().contains("without an email"), "{err}");
}

/// gcloud succeeded but printed no usable token: the message names the account, says nothing
/// of what was printed, and does not suggest a login that would not help.
#[test]
fn output_that_is_not_a_usable_token_names_the_account() {
    let fake = FakeGcloud::printing_token("Updates are available");
    let failure = |fake: &FakeGcloud| fake.source().fetch().unwrap_err().message().to_string();
    let prefix = "Could not get a Google identity token for alice@example.com: ";
    assert_eq!(
        failure(&fake),
        format!("{prefix}gcloud did not return an ID token.")
    );
    fake.set_token(&token_for(ACCOUNT, 0));
    assert_eq!(
        failure(&fake),
        format!("{prefix}gcloud returned an expired token.")
    );
    fake.set_token(&token_for("bob@example.com", 3600));
    assert!(failure(&fake).starts_with(prefix));
}

#[test]
fn a_hung_gcloud_is_killed_with_its_whole_process_group() {
    let fake = FakeGcloud::new("sleep 30 &\necho $! > \"$DIR/bgpid\"\nsleep 30");
    let started = Instant::now();
    let err = fake
        .source()
        .with_timeout(Duration::from_millis(500))
        .fetch()
        .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );
    assert!(err.message().contains("did not finish"), "{err}");
    assert_dies(&fake.read("bgpid"));
}

#[test]
fn a_helper_left_behind_after_success_is_killed_and_does_not_hold_the_fetch() {
    let fake = FakeGcloud::new("sleep 30 &\necho $! > \"$DIR/bgpid\"\ncat \"$DIR/token\"");
    fake.set_token(&token_for(ACCOUNT, 3600));
    let started = Instant::now();
    fake.source().fetch().unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
    assert_dies(&fake.read("bgpid"));
}

#[test]
fn oversized_output_is_bounded_and_refused() {
    let fake = FakeGcloud::new("head -c 2000000 /dev/zero | tr '\\0' 'a'");
    let err = fake.source().fetch().unwrap_err();
    assert!(err.message().contains("more than 64 KiB"), "{err}");
    // A valid token followed by padding past the cap is refused too, not cut back to the token.
    let fake = FakeGcloud::new("cat \"$DIR/token\"\nhead -c 70000 /dev/zero | tr '\\0' ' '");
    fake.set_token(&token_for(ACCOUNT, 3600));
    let err = fake.source().fetch().unwrap_err();
    assert!(err.message().contains("more than 64 KiB"), "{err}");
}

#[test]
fn a_missing_program_is_a_clear_error() {
    let err = GcloudSource::new(Some("/nonexistent/gcloud".into()), ACCOUNT.into())
        .fetch()
        .unwrap_err();
    assert!(
        err.message().contains("cannot run /nonexistent/gcloud"),
        "{err}"
    );
    assert!(!err.message().contains("gcloud auth login"), "{err}");
}

#[test]
fn path_resolution_uses_absolute_entries_only() {
    let fake = FakeGcloud::new("exit 0");
    let dir = fake.dir.path();
    let joined =
        std::env::join_paths([PathBuf::from("."), PathBuf::from("rel"), dir.to_path_buf()])
            .unwrap();
    assert_eq!(find_on_path(Some(joined)), Some(fake.path()));
    // A `gcloud` in a relative entry is never used, even when it exists there.
    let cwd = std::env::current_dir().unwrap();
    let mut relative = PathBuf::new();
    for _ in cwd.components().skip(1) {
        relative.push("..");
    }
    relative.push(dir.strip_prefix("/").unwrap());
    assert!(relative.is_relative() && relative.join("gcloud").exists());
    let rel_only = std::env::join_paths([relative]).unwrap();
    assert_eq!(find_on_path(Some(rel_only)), None);
    assert_eq!(find_on_path(None), None);
}

#[test]
fn accounts_must_be_emails_that_cannot_be_options() {
    for ok in ["alice@example.com", "a.b+c@corp.example.org"] {
        assert!(validate_account(ok).is_ok(), "{ok}");
    }
    for bad in [
        "",
        "alice",
        "-alice@example.com",
        "a b@example.com",
        "@example.com",
        "a@",
        "a@b@c",
        "svc@proj.iam.gserviceaccount.com",
        "SVC@PROJ.IAM.GSERVICEACCOUNT.COM",
    ] {
        assert!(validate_account(bad).is_err(), "{bad}");
    }
}

#[test]
fn error_line_takes_the_first_error_line() {
    assert_eq!(
        error_line(b"WARNING: x\nERROR: first.\nERROR: second\n").as_deref(),
        Some("ERROR: first")
    );
    assert_eq!(error_line(b"nothing here"), None);
    assert_eq!(
        error_line(b"ERROR: a\x1b[31mred").as_deref(),
        Some("ERROR: a[31mred")
    );
}

/// The managed path end to end with the fake gcloud: concurrent callers on a current-thread
/// runtime share one gcloud run, and the warm token is then served synchronously.
#[test]
fn concurrent_prepares_on_a_current_thread_runtime_run_gcloud_once() {
    let fake = FakeGcloud::new("sleep 0.2\necho run >> \"$DIR/count\"\ncat \"$DIR/token\"");
    fake.set_token(&token_for(ACCOUNT, 3600));
    let managed = std::sync::Arc::new(crate::managed::ManagedToken::new(std::sync::Arc::new(
        fake.source(),
    )));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(async {
        let (a, b, c) = tokio::join!(managed.ensure(), managed.ensure(), managed.ensure());
        a.unwrap();
        b.unwrap();
        c.unwrap();
    });
    assert_eq!(fake.runs(), 1);
    assert!(
        managed
            .current()
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("Bearer ey")
    );
}

#[test]
fn only_a_gcloud_that_was_found_is_remembered() {
    let found = OnceLock::new();
    let path = PathBuf::from("/opt/gcloud/bin/gcloud");
    assert_eq!(remember_found(&found, || None), None);
    // Installed since: found, and not searched for again.
    assert_eq!(
        remember_found(&found, || Some(path.clone())),
        Some(path.clone())
    );
    assert_eq!(
        remember_found(&found, || panic!("searched again")),
        Some(path)
    );
}

/// A child that does not go away (here: one nobody killed) holds the fetch for the grace only.
#[test]
fn reaping_gives_up_after_the_grace() {
    let child = std::process::Command::new("sleep")
        .arg("3")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let started = Instant::now();
    assert!(reap(child, Duration::from_millis(50)).unwrap().is_none());
    assert!(started.elapsed() < Duration::from_secs(2));

    let mut child = std::process::Command::new("sleep")
        .arg("3")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    child.kill().unwrap();
    assert!(reap(child, Duration::from_secs(5)).unwrap().is_some());
}
