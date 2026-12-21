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

//! The `gcloud` source: `gcloud auth print-identity-token --account <pinned account>`.
//!
//! # Invariants
//! The argv is fixed. The program is the configured absolute path, or `gcloud` resolved once
//! per process from the absolute entries of `PATH` (relative entries are skipped). It runs with
//! no shell, working directory `/`, stdin from `/dev/null`, `CLOUDSDK_CORE_DISABLE_PROMPTS=1`,
//! no client credential variables, and in its own process group. The group is killed with
//! `SIGKILL` once the process exits or after the timeout (10 s), so no helper it started
//! outlives the fetch, unless the client itself exits first: Ctrl-C, `SIGTERM`, `SIGKILL` or
//! a normal exit during a background refresh leaves the group running until it ends by
//! itself, since it is outside the terminal's process group. A parent-death signal would need
//! `unsafe` code between fork and exec. stdout and stderr are drained and bounded (stdout over
//! the bound is refused); stdout is never logged. The hint is the first stderr line starting
//! with `ERROR:`. With a pinned account a machine with no user login fails instead of
//! returning its service account's token, and the token's `email` is checked against the pin
//! as well.

use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::sync::mpsc;
use std::time::{Duration, Instant, SystemTime};

use super::{FetchedToken, TokenSource};
use crate::error::{AuthError, LocalFailure};
use crate::resolve::is_credential_env_var;

pub(crate) const GCLOUD_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a killed gcloud may take to be reaped, and its pipes to close.
const KILL_GRACE: Duration = Duration::from_secs(1);
const MAX_STDOUT_BYTES: usize = 64 * 1024;
const MAX_STDERR_BYTES: usize = 64 * 1024;
const MAX_HINT_CHARS: usize = 400;

/// Validates a pinned account: a user's email address that cannot be read as an option.
/// Service accounts are refused: gcloud's identity tokens for them may carry no `email`, so
/// the pin could never be checked; a VM uses `gce_metadata` instead.
pub(crate) fn validate_account(account: &str) -> Result<(), String> {
    if account
        .to_ascii_lowercase()
        .ends_with(".gserviceaccount.com")
    {
        return Err(
            "`account` is a service account; use source = \"gce_metadata\" on a VM".to_string(),
        );
    }
    let ok = !account.is_empty()
        && account.len() <= 254
        && !account.starts_with('-')
        && account.bytes().all(|b| b.is_ascii_graphic())
        && account.split_once('@').is_some_and(|(user, domain)| {
            !user.is_empty() && !domain.is_empty() && !domain.contains('@')
        });
    if ok {
        Ok(())
    } else {
        Err("`account` must be an email address".to_string())
    }
}

#[derive(Debug)]
pub(crate) struct GcloudSource {
    program: Option<PathBuf>,
    account: String,
    timeout: Duration,
}

impl GcloudSource {
    /// `program` is an absolute path from the credentials file, or `None` to resolve `gcloud`
    /// from `PATH`.
    pub(crate) fn new(program: Option<PathBuf>, account: String) -> Self {
        Self {
            program,
            account,
            timeout: GCLOUD_TIMEOUT,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    fn program(&self) -> Result<PathBuf, AuthError> {
        if let Some(p) = &self.program {
            return Ok(p.clone());
        }
        static RESOLVED: OnceLock<PathBuf> = OnceLock::new();
        remember_found(&RESOLVED, || find_on_path(std::env::var_os("PATH"))).ok_or_else(|| {
            self.failure(
                "gcloud was not found in an absolute PATH entry; install it or set `gcloud_path`",
            )
        })
    }

    /// A failure that logging in cannot fix (gcloud missing, not runnable, hung).
    fn failure(&self, detail: &str) -> AuthError {
        AuthError::new(
            LocalFailure::TokenUnavailable,
            format!(
                "Could not get a Google identity token for {}: {detail}.",
                self.account
            ),
        )
    }

    /// gcloud ran and refused: the account is not logged in, or must re-authenticate.
    fn login_failure(&self, detail: &str) -> AuthError {
        let account = &self.account;
        AuthError::new(
            LocalFailure::TokenUnavailable,
            format!(
                "Could not get a Google identity token for {account}: {detail}. Run `gcloud auth \
                 login {account}`."
            ),
        )
    }
}

impl TokenSource for GcloudSource {
    fn fetch(&self) -> Result<FetchedToken, AuthError> {
        let program = self.program()?;
        let fetched_at = SystemTime::now();
        let out = run_bounded(
            &program,
            &["auth", "print-identity-token", "--account", &self.account],
            self.timeout,
        )
        .map_err(|e| match e {
            RunError::Spawn(err) => {
                self.failure(&format!("cannot run {}: {err}", program.display()))
            }
            RunError::TimedOut => self.failure(&format!(
                "gcloud did not finish within {} s",
                self.timeout.as_secs_f32()
            )),
        })?;
        if !out.success {
            let detail = error_line(&out.stderr).unwrap_or_else(|| match out.code {
                Some(code) => format!("gcloud exited with status {code}"),
                None => "gcloud was killed by a signal".to_string(),
            });
            crate::token_file::scrub(out.stdout);
            return Err(self.login_failure(&detail));
        }
        // An ID token is a few KiB: more than the cap is not one, and a cut-off prefix must not
        // be read as one.
        if out.stdout_overflowed {
            crate::token_file::scrub(out.stdout);
            return Err(self.failure(&format!(
                "gcloud printed more than {} KiB, which is not an ID token",
                MAX_STDOUT_BYTES / 1024
            )));
        }
        let stdout = String::from_utf8(out.stdout).map_err(|e| {
            crate::token_file::scrub(e.into_bytes());
            self.failure("gcloud printed something that is not a token")
        })?;
        FetchedToken::accept(stdout, fetched_at, Some(&self.account), "gcloud")
            .map_err(|e| self.failure(e.message()))
    }

    fn describe(&self) -> String {
        format!("gcloud (account {})", self.account)
    }

    fn rejection_hint(&self) -> String {
        format!("Run `gcloud auth login {}`.", self.account)
    }
}

/// The first stderr line starting with `ERROR:`, without control characters and bounded.
pub(crate) fn error_line(stderr: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(stderr);
    let line = text.lines().find(|l| l.starts_with("ERROR:"))?;
    let clean: String = line
        .chars()
        .filter(|c| !c.is_control())
        .take(MAX_HINT_CHARS)
        .collect();
    Some(clean.trim_end().trim_end_matches('.').to_string())
}

/// The remembered path, or what `find` returns now. Only a path that was found is remembered, so
/// a long-lived process finds a gcloud installed after its first try.
fn remember_found(
    found: &OnceLock<PathBuf>,
    find: impl FnOnce() -> Option<PathBuf>,
) -> Option<PathBuf> {
    if let Some(path) = found.get() {
        return Some(path.clone());
    }
    let path = find()?;
    Some(found.get_or_init(|| path).clone())
}

pub(crate) fn find_on_path(path_var: Option<std::ffi::OsString>) -> Option<PathBuf> {
    let path_var = path_var?;
    std::env::split_paths(&path_var)
        .filter(|dir| dir.is_absolute())
        .map(|dir| dir.join("gcloud"))
        .find(|candidate| is_executable(candidate))
}

fn is_executable(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        meta.is_file() && meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        meta.is_file()
    }
}

pub(crate) struct RunOutput {
    pub(crate) success: bool,
    pub(crate) code: Option<i32>,
    /// At most [`MAX_STDOUT_BYTES`]; see `stdout_overflowed`.
    pub(crate) stdout: Vec<u8>,
    /// The program printed more than [`MAX_STDOUT_BYTES`] on stdout, so `stdout` is cut short.
    pub(crate) stdout_overflowed: bool,
    pub(crate) stderr: Vec<u8>,
}

#[derive(Debug)]
pub(crate) enum RunError {
    Spawn(std::io::Error),
    TimedOut,
}

/// Reads `reader` to its end, keeping at most `cap` bytes; the flag says whether more came.
/// The rest is read and dropped, so the program never blocks on a full pipe.
fn drain(mut reader: impl Read, cap: usize) -> (Vec<u8>, bool) {
    let mut buf = Vec::new();
    let mut overflowed = false;
    let mut chunk = [0u8; 8192];
    loop {
        match reader.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                let room = cap.saturating_sub(buf.len());
                overflowed |= n > room;
                buf.extend_from_slice(&chunk[..n.min(room)]);
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => break,
        }
    }
    chunk.fill(0);
    (buf, overflowed)
}

/// The command for `program args`, without the client credential variables among `env_names`.
fn command(
    program: &Path,
    args: &[&str],
    env_names: impl Iterator<Item = std::ffi::OsString>,
) -> Command {
    let mut cmd = Command::new(program);
    cmd.args(args)
        .current_dir("/")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env("CLOUDSDK_CORE_DISABLE_PROMPTS", "1")
        .env("CLOUDSDK_COMPONENT_MANAGER_DISABLE_UPDATE_CHECK", "1");
    for name in env_names {
        if is_credential_env_var(&name) {
            cmd.env_remove(name);
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        cmd.process_group(0);
    }
    cmd
}

/// Runs `program args` under the rules in the module docs.
pub(crate) fn run_bounded(
    program: &Path,
    args: &[&str],
    timeout: Duration,
) -> Result<RunOutput, RunError> {
    let mut cmd = command(program, args, std::env::vars_os().map(|(name, _)| name));
    let mut child = spawn(&mut cmd).map_err(RunError::Spawn)?;
    let (out_tx, out_rx) = mpsc::channel();
    let (err_tx, err_rx) = mpsc::channel();
    let readers = (|| -> std::io::Result<()> {
        if let Some(stdout) = child.stdout.take() {
            std::thread::Builder::new()
                .name("gcloud-stdout".into())
                .spawn(move || {
                    let _ = out_tx.send(drain(stdout, MAX_STDOUT_BYTES));
                })?;
        }
        if let Some(stderr) = child.stderr.take() {
            std::thread::Builder::new()
                .name("gcloud-stderr".into())
                .spawn(move || {
                    let _ = err_tx.send(drain(stderr, MAX_STDERR_BYTES));
                })?;
        }
        Ok(())
    })();
    if let Err(err) = readers {
        kill_group(&mut child);
        let _ = reap(child, KILL_GRACE);
        return Err(RunError::Spawn(err));
    }
    let deadline = Instant::now() + timeout;
    let exited = wait_for_exit_without_reaping(&mut child, deadline);
    kill_group(&mut child);
    let status = reap(child, KILL_GRACE);
    // The group is dead, so the pipes close; a helper that escaped the group cannot hold the
    // fetch open for more than a second.
    let (stdout, stdout_overflowed) = out_rx.recv_timeout(KILL_GRACE).unwrap_or_default();
    let (stderr, _) = err_rx.recv_timeout(KILL_GRACE).unwrap_or_default();
    if !exited {
        crate::token_file::scrub(stdout);
        return Err(RunError::TimedOut);
    }
    let status = status.map_err(RunError::Spawn)?.ok_or(RunError::TimedOut)?;
    Ok(RunOutput {
        success: status.success(),
        code: status.code(),
        stdout,
        stdout_overflowed,
        stderr,
    })
}

/// Reaps `child`, which has exited or been killed; `None` when it is not gone within `grace`. A
/// killed process stuck in the kernel (on a dead network mount, say) goes only when that call
/// returns, so a thread is then left to reap it and the fetch does not wait.
fn reap(
    mut child: std::process::Child,
    grace: Duration,
) -> std::io::Result<Option<std::process::ExitStatus>> {
    let deadline = Instant::now() + grace;
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(Some(status));
        }
        if Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    // Best effort: without a thread the process is reaped when this one exits.
    let _ = std::thread::Builder::new()
        .name("gcloud-reaper".into())
        .spawn(move || child.wait());
    Ok(None)
}

/// Spawns `cmd`, retrying briefly while the program is open for writing elsewhere (`ETXTBSY`),
/// as it is for a moment while gcloud is being updated, or after another thread wrote it and
/// a concurrent fork still holds the descriptor.
fn spawn(cmd: &mut Command) -> std::io::Result<std::process::Child> {
    let mut attempts = 0;
    loop {
        match cmd.spawn() {
            #[cfg(unix)]
            Err(e)
                if e.raw_os_error() == Some(rustix::io::Errno::TXTBSY.raw_os_error())
                    && attempts < 20 =>
            {
                attempts += 1;
                std::thread::sleep(Duration::from_millis(25));
            }
            other => return other,
        }
    }
}

/// Waits until the child exits or `deadline`; on Unix the child is left unreaped so its
/// process-group ID cannot be reused before the group is killed.
#[cfg(unix)]
fn wait_for_exit_without_reaping(child: &mut std::process::Child, deadline: Instant) -> bool {
    use rustix::process::{Pid, WaitId, WaitIdOptions};
    let Some(pid) = i32::try_from(child.id()).ok().and_then(Pid::from_raw) else {
        // Not a process ID this platform can name; `try_wait` reaps, which only loses the
        // group-ID reservation, and the group kill below then reaches nothing.
        return wait_for_exit_reaping(child, deadline);
    };
    loop {
        // `NOWAIT` leaves the child waitable, so its process-group ID stays reserved.
        match rustix::process::waitid(
            WaitId::Pid(pid),
            WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
        ) {
            Ok(Some(_)) => return true,
            Ok(None) | Err(rustix::io::Errno::INTR) => {}
            Err(_) => return true,
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(not(unix))]
fn wait_for_exit_without_reaping(child: &mut std::process::Child, deadline: Instant) -> bool {
    wait_for_exit_reaping(child, deadline)
}

fn wait_for_exit_reaping(child: &mut std::process::Child, deadline: Instant) -> bool {
    loop {
        if let Ok(Some(_)) | Err(_) = child.try_wait() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(unix)]
fn kill_group(child: &mut std::process::Child) {
    // The group this child leads; its ID stays reserved until the child is reaped, which
    // happens after this call.
    if let Some(pgid) = i32::try_from(child.id())
        .ok()
        .and_then(rustix::process::Pid::from_raw)
    {
        // The group may be gone already; nothing is left to kill then.
        let _ = rustix::process::kill_process_group(pgid, rustix::process::Signal::KILL);
    } else {
        let _ = child.kill();
    }
}

#[cfg(not(unix))]
fn kill_group(child: &mut std::process::Child) {
    let _ = child.kill();
}

#[cfg(all(test, unix))]
pub(crate) mod tests;
